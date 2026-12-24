package eval

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/weftbase/weft/internal/jsonstr"
	"github.com/weftbase/weft/journal"
)

const (
	caseFormat = "1"     // weft_case
	maxCase    = 1 << 20 // bytes of a file
	nameRule   = "use 1 to 64 characters of a-z, 0-9 and -, the first a letter or a digit"
)

var caseName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// testCase is one case file. Values inside args, results, output and
// values are as encoding/json decodes them with UseNumber: a number keeps
// the characters it has in the file.
type testCase struct {
	name    string
	title   string
	must    bool
	values  map[string]any
	history []historyItem
	tools   map[string][]answer
	turns   []turn
	checks  *checks

	// doc is the whole file without title, tags and from: what suite_hash
	// counts.
	doc map[string]any
}

// names lists where the case names a tool beside its own checks. History
// does not count.
func (c *testCase) names(tool string) (places []string) {
	if _, ok := c.tools[tool]; ok {
		places = append(places, "tools")
	}
	is := func(c call) bool { return c.tool == tool }
	for i, t := range c.turns {
		at := "turns" + item(i).shown
		if _, ok := t.approvals[tool]; ok {
			places = append(places, at+".approvals")
		}
		if t.checks == nil {
			continue
		}
		if slices.ContainsFunc(t.checks.calls, is) {
			places = append(places, at+".checks.calls")
		}
		if slices.ContainsFunc(t.checks.waitsFor, is) {
			places = append(places, at+".checks.waits_for")
		}
	}
	return places
}

// historyItem is one message of the earlier conversation: a person's when
// user is set, else the model's.
type historyItem struct {
	user, assistant string
	calls           []historyCall
}

type historyCall struct {
	tool   string
	args   map[string]any
	answer answer
}

// answer is what a tool gives for a call.
type answer struct {
	args    map[string]any // nil matches every call
	result  any
	failure string // the text of "error"; "" when there is a result
	once    bool
}

type turn struct {
	user      string
	values    map[string]any
	approvals map[string]decision
	checks    *checks
}

type decision struct {
	approve bool
	reason  string // of a denial
}

// checks are those of a turn or of the whole case.
type checks struct {
	answerHas, answerLacks []string
	output                 map[string]any
	calls                  []call
	neverCalls             []string
	waitsFor               []call
	goChecks               []string
}

// anyTimes is the "times" of a call written as "any".
const anyTimes = -1

type call struct {
	tool  string
	args  map[string]any
	times int
}

// suiteHash is the id of what the cases say: "e1:" and the SHA-256 of
// their canonical form. Results are compared by it, so another way to
// count takes another tag.
func suiteHash(cases []*testCase) string {
	sum := sha256.Sum256(canonicalSuite(cases))
	return "e1:" + hex.EncodeToString(sum[:])
}

func canonicalSuite(cases []*testCase) []byte {
	all := map[string]any{}
	for _, c := range cases {
		all[c.name] = c.doc
	}
	return appendJSON(nil, all)
}

// appendJSON writes a value of a case file: no spaces, keys sorted by
// their bytes, texts as RFC 8785 writes them, and numbers with the
// characters they have in the file. journal.Canonicalize takes no
// fraction, so it writes the texts only.
func appendJSON(b []byte, v any) []byte {
	switch v := v.(type) {
	case map[string]any:
		b = append(b, '{')
		for i, k := range slices.Sorted(maps.Keys(v)) {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(appendJSON(b, k), ':')
			b = appendJSON(b, v[k])
		}
		return append(b, '}')
	case []any:
		b = append(b, '[')
		for i, e := range v {
			if i > 0 {
				b = append(b, ',')
			}
			b = appendJSON(b, e)
		}
		return append(b, ']')
	case json.Number:
		return append(b, v...)
	case string:
		quoted, err := json.Marshal(v)
		if err == nil {
			quoted, err = journal.Canonicalize(quoted)
		}
		if err != nil { // the reader let only valid UTF-8 in
			panic("eval: a text without a JSON form: " + err.Error())
		}
		return append(b, quoted...)
	case bool:
		return strconv.AppendBool(b, v)
	default:
		return append(b, "null"...)
	}
}

// loader reads the files of one suite and collects what is wrong.
type loader struct {
	suite    string
	agent    agent
	goChecks []string        // the names Setup registered
	named    map[string]bool // those a case names
	unread   bool            // a file was not read, so named is not complete
	problems []string
}

func (l *loader) problem(format string, args ...any) {
	l.problems = append(l.problems, fmt.Sprintf(format, args...))
}

// folder reads every case, in the order of their names.
func (l *loader) folder(fsys fs.FS) ([]*testCase, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	var cases []*testCase
	found := false
	lower := map[string]string{}
	for _, e := range entries {
		file := e.Name()
		where := plain(l.suite + "/" + file)
		name, isCase := strings.CutSuffix(file, ".json")
		switch {
		case e.IsDir():
			l.problem("%s: a folder is refused: a suite is one folder of case files", where)
			continue
		case strings.HasPrefix(file, "."), file == "README.md":
			continue
		case !isCase:
			l.problem("%s: only case files (.json), a README.md and files whose name starts with a dot belong here", where)
			continue
		}
		found = true
		if !caseName.MatchString(name) {
			l.problem("%s: the case name is refused: %s", where, nameRule)
		}
		if other, ok := lower[strings.ToLower(name)]; ok {
			l.problem("%s: the name differs from %s only in upper and lower case", where, plain(other))
		}
		lower[strings.ToLower(name)] = file

		data, err := readFile(fsys, file)
		if err != nil {
			l.problem("%s: %v", where, err)
			l.unread = true
			continue
		}
		cases = append(cases, l.file(where, name, data))
	}
	if !found {
		l.problem("the folder holds no case")
	}
	return cases, nil
}

// readFile reads at most one byte over the limit. Its error does not name
// the file.
func readFile(fsys fs.FS, name string) (data []byte, err error) {
	defer func() {
		if e := (*fs.PathError)(nil); errors.As(err, &e) {
			err = e.Err
		}
	}()
	// Before Open, which waits for a writer when a link leads to a pipe.
	info, err := fs.Stat(fsys, name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	f, err := fsys.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	data, err = io.ReadAll(io.LimitReader(f, maxCase+1))
	if err == nil && len(data) > maxCase {
		err = errors.New("the file is over the limit of 1 MiB")
	}
	return data, err
}

// file reads one case. What it returns is whole only when it added no
// problem.
func (l *loader) file(where, name string, data []byte) *testCase {
	d := &document{lines: map[string]int{}}
	c := &testCase{name: name}
	if v, ok := d.read(data); !ok {
		l.unread = true
	} else {
		r := &caseReader{loader: l, document: d}
		r.testCase(c, node{r: r, v: v})
	}
	// In the order of the file, for whoever goes through it.
	slices.SortStableFunc(d.found, func(a, b found) int { return a.line - b.line })
	for _, f := range d.found {
		field := strings.TrimPrefix(f.path, ".")
		if field != "" {
			field += ": "
		}
		l.problem("%s:%d: %s%s", where, f.line, field, f.reason)
	}
	return c
}

// document is the JSON of one file with the line of each field.
type document struct {
	found []found

	data  []byte
	dec   *json.Decoder
	err   error
	at    int64 // up to where line was counted
	line  int
	path  []step         // to the value being read
	lines map[string]int // by path, down to maxPath steps
}

// step is one step of a path: the key of an object or the index of a list.
type step struct {
	exact string // for lines: another key has another one
	shown string // for people
}

func item(i int) step {
	s := "[" + strconv.Itoa(i) + "]"
	return step{s, s}
}

var plainKey = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

func field(key string) step {
	if plainKey.MatchString(key) {
		return step{"." + key, "." + key}
	}
	sum := sha256.Sum256([]byte(key))
	return step{"[" + hex.EncodeToString(sum[:]) + "]", "[" + quote(key) + "]"}
}

// private are the fields whose content is the user's: a key in it may be
// personal data, so a problem names the field and the line only.
var private = []string{".args", ".result", ".output", ".values"}

// found is one problem of a file.
type found struct {
	line         int
	path, reason string
}

// maxPath bounds the depth to which lines are kept: a file can nest
// thousands of levels. A deeper field has the line of the one above it.
const maxPath = 16

// read decodes data. It is false when data is no JSON at all; a key
// written twice is a problem beside others.
func (d *document) read(data []byte) (v any, ok bool) {
	refuse := func(line int, reason string) (any, bool) {
		d.found = append(d.found, found{line, "", reason})
		return nil, false
	}
	if bytes.HasPrefix(data, []byte("\ufeff")) {
		return refuse(1, "the file starts with a byte order mark: save it as UTF-8 without one")
	}
	// A JSON text has no line end, so every text is within one line.
	for i, line := range bytes.Split(data, []byte("\n")) {
		if !jsonstr.Valid(json.RawMessage(line)) {
			return refuse(i+1, `the line is not valid UTF-8, or has half of a character written as \ud800 to \udfff`)
		}
	}
	// The whole at once first: it finds text after the object, and bounds
	// how deep value recurses.
	var whole json.RawMessage
	if err := json.Unmarshal(data, &whole); err != nil {
		offset := len(data)
		if e := (*json.SyntaxError)(nil); errors.As(err, &e) {
			offset = min(offset, max(0, int(e.Offset)-1))
		}
		return refuse(1+bytes.Count(data[:offset], []byte("\n")), "the file is not one JSON object: "+strings.TrimPrefix(err.Error(), "json: "))
	}
	d.data, d.line = data, 1
	d.dec = json.NewDecoder(bytes.NewReader(data))
	d.dec.UseNumber()
	v = d.value()
	if d.err != nil {
		return refuse(d.line, "the file is not one JSON object: "+d.err.Error())
	}
	if _, isObject := v.(map[string]any); !isObject {
		return refuse(1, "the file is not one JSON object")
	}
	return v, true
}

// token returns the next token and moves line to it.
func (d *document) token() json.Token {
	if d.err != nil {
		return nil
	}
	var t json.Token
	t, d.err = d.dec.Token()
	end := d.dec.InputOffset()
	d.line += bytes.Count(d.data[d.at:end], []byte("\n"))
	d.at = end
	return t
}

func (d *document) value() any {
	t := d.token()
	if len(d.path) <= maxPath {
		path := ""
		for _, s := range d.path {
			path += s.exact
		}
		if _, ok := d.lines[path]; !ok { // a second key is refused below
			d.lines[path] = d.line
		}
	}
	child := func(s step) any {
		d.path = append(d.path, s)
		defer func() { d.path = d.path[:len(d.path)-1] }()
		return d.value()
	}
	switch t {
	case json.Delim('['):
		list := []any{}
		for d.err == nil && d.dec.More() {
			list = append(list, child(item(len(list))))
		}
		d.token()
		return list
	case json.Delim('{'):
		object := map[string]any{}
		for d.err == nil && d.dec.More() {
			key, _ := d.token().(string)
			line := d.line
			v := child(field(key))
			if _, twice := object[key]; twice {
				d.twice(line, key)
				continue
			}
			object[key] = v
		}
		d.token()
		return object
	}
	return t
}

// twice refuses the second key of that name in the object being read.
func (d *document) twice(line int, key string) {
	path := ""
	for _, s := range d.path[:min(len(d.path), maxPath)] {
		path += s.shown
		if slices.Contains(private, s.shown) {
			d.found = append(d.found, found{line, path, "a key in it is written twice"})
			return
		}
	}
	d.found = append(d.found, found{line, path + field(key).shown, "the key is written twice"})
}

// caseReader checks the decoded file against format 1 and the agent.
type caseReader struct {
	*loader
	*document
	hasChecks bool // some "checks" is there, right or wrong
}

// node is a value of the file with its place.
type node struct {
	r           *caseReader
	path, shown string // the place, as step has it
	depth       int    // steps in path
	sealed      bool   // inside a private field: shown stays that field's
	v           any
}

// step is the value v one step below n. A path ends at maxPath, as lines
// does.
func (n node) step(s step, v any) node {
	n.v = v
	if n.depth++; n.depth <= maxPath {
		n.path += s.exact
		if !n.sealed {
			n.shown += s.shown
		}
	}
	return n
}

// seal is n as a private field.
func (n node) seal() node {
	n.sealed = true
	return n
}

// fail adds a problem. A field that is not there has the line of the
// nearest one above it.
func (n node) fail(format string, args ...any) {
	path := n.path
	line, ok := n.r.lines[path]
	for !ok {
		path = path[:max(0, strings.LastIndexAny(path, ".["))]
		line, ok = n.r.lines[path]
	}
	n.r.found = append(n.r.found, found{line, n.shown, fmt.Sprintf(format, args...)})
}

// object is the value as an object; nil, with a problem, when it is none.
func (n node) object() map[string]any {
	m, ok := n.v.(map[string]any)
	if !ok {
		n.fail("must be an object {…}")
	}
	return m
}

// filled is object, and an empty one is a problem too.
func (n node) filled() map[string]any {
	m := n.object()
	if m != nil && len(m) == 0 {
		n.fail("is empty: fill it in or leave it out")
	}
	return m
}

// fields reads an object of the format: every other field is a problem.
func (n node) fields(known ...string) {
	for _, key := range slices.Sorted(maps.Keys(n.object())) {
		if !slices.Contains(known, key) {
			n.child(key).fail("unknown field; %s", choice(slices.Clone(known)))
		}
	}
}

func (n node) child(key string) node {
	m, _ := n.v.(map[string]any)
	return n.step(field(key), m[key])
}

// get is the field key, when it is there.
func (n node) get(key string) (node, bool) {
	m, _ := n.v.(map[string]any)
	_, ok := m[key]
	return n.child(key), ok
}

// need is get for a required field.
func (n node) need(key string) (node, bool) {
	c, ok := n.get(key)
	if _, isObject := n.v.(map[string]any); !ok && isObject {
		c.fail("is missing")
	}
	return c, ok
}

// each calls fn with every member of an object that must not be empty.
func (n node) each(fn func(key string, n node)) {
	for _, key := range slices.Sorted(maps.Keys(n.filled())) {
		fn(key, n.child(key))
	}
}

// items are those of a list, which must not be empty.
func (n node) items() []node {
	list, ok := n.v.([]any)
	if !ok {
		n.fail("must be a list […]")
	} else if len(list) == 0 {
		n.fail("is empty: fill it in or leave it out")
	}
	out := make([]node, len(list))
	for i, v := range list {
		out[i] = n.step(item(i), v)
	}
	return out
}

func (n node) text() string {
	s, ok := n.v.(string)
	if !ok {
		n.fail("must be a text")
	} else if strings.TrimSpace(s) == "" {
		n.fail("must not be empty")
	}
	return s
}

func (n node) texts() []string {
	var out []string
	for _, i := range n.items() {
		out = append(out, i.text())
	}
	return out
}

// flag reads the optional field key, true or false.
func (n node) flag(key string) bool {
	c, ok := n.get(key)
	b, isBool := c.v.(bool)
	if ok && !isBool {
		c.fail("must be true or false")
	}
	return b
}

// tool reads the name of a tool in a place that gives no answers.
func (n node) tool() string {
	name := n.text()
	if strings.TrimSpace(name) != "" {
		if reason := n.r.agent.refuse(name, false); reason != "" {
			n.fail("%s", reason)
		}
	}
	return name
}

// args reads the optional arguments of a call of tool.
func (n node) args(tool string) map[string]any {
	a, ok := n.get("args")
	if !ok {
		return nil
	}
	m := a.object()
	a.seal().declared("the tool "+quote(tool), n.r.agent.schemas(tool))
	return m
}

// closed reports whether a schema's properties tell every name it takes:
// format 1 judges names only there.
func closed(schema map[string]any) bool {
	if _, listed := schema["properties"].(map[string]any); !listed {
		return false
	}
	for _, key := range []string{"patternProperties", "$ref", "anyOf", "oneOf", "allOf"} {
		if _, ok := schema[key]; ok {
			return false
		}
	}
	additional, ok := schema["additionalProperties"]
	return !ok || additional == false
}

// declared refuses the names, at every depth, that none of the schemas
// has. A name is judged only where each of them is closed or has it.
func (n node) declared(owner string, schemas []any) {
	if len(schemas) == 0 {
		return
	}
	if list, ok := n.v.([]any); ok {
		var items []any
		for _, s := range schemas {
			s, _ := s.(map[string]any)
			if _, tuple := s["prefixItems"]; tuple {
				return
			}
			items = append(items, s["items"])
		}
		for i, v := range list {
			n.step(item(i), v).declared(owner, items)
		}
		return
	}
	object, _ := n.v.(map[string]any)
	for _, key := range slices.Sorted(maps.Keys(object)) {
		var has, names []any
		judged := true
		for _, s := range schemas {
			s, _ := s.(map[string]any)
			properties, _ := s["properties"].(map[string]any)
			if p, ok := properties[key]; ok {
				has = append(has, p)
				continue
			}
			judged = judged && closed(s)
			for name := range properties {
				names = append(names, name)
			}
		}
		switch {
		case !judged:
		case len(has) > 0:
			n.child(key).declared(owner, has)
		default:
			n.child(key).fail("a field on this line is not one %s has here; %s", owner, choice(texts(names)))
		}
	}
}

func texts(list []any) []string {
	var out []string
	for _, v := range list {
		out = append(out, v.(string))
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// testCase reads the whole file.
func (r *caseReader) testCase(c *testCase, n node) {
	// Another format has other fields: nothing else is said then.
	if v, ok := n.get("weft_case"); ok {
		if number, _ := v.v.(json.Number); number != caseFormat {
			v.fail("must be %s, the only format this weft reads; a higher one needs a newer weft", caseFormat)
			r.unread = true
			return
		}
	}
	n.fields("weft_case", "title", "must", "tags", "from", "values", "history", "tools", "turns", "checks")
	n.need("weft_case")
	if title, ok := n.need("title"); ok {
		c.title = title.text()
	}
	c.must = n.flag("must")
	if tags, ok := n.get("tags"); ok {
		tags.texts()
	}
	if from, ok := n.get("from"); ok {
		from.fields("session", "turn")
		if s, ok := from.need("session"); ok {
			s.text()
		}
		if t, ok := from.get("turn"); ok {
			t.text()
		}
	}
	values := &promptValues{set: map[string]any{}}
	if v, ok := n.get("values"); ok {
		c.values = values.read(v)
	}
	if h, ok := n.get("history"); ok {
		c.history = h.history()
	}
	if t, ok := n.get("tools"); ok {
		c.tools = map[string][]answer{}
		t.each(func(name string, n node) {
			if reason := r.agent.refuse(name, true); reason != "" {
				n.fail("%s", reason)
			}
			c.tools[name] = n.answers(name)
		})
	}
	if turns, ok := n.need("turns"); ok {
		items := turns.items()
		for i, t := range items {
			for _, name := range slices.Sorted(maps.Keys(c.values)) {
				if v, ok := t.child("values").seal().get(name); ok && i == 0 {
					v.fail("the case's values set the value on this line too: write it in one of the two places")
				}
			}
			c.turns = append(c.turns, t.turn(values, i == 0, i == len(items)-1))
		}
	}
	if v, ok := n.get("checks"); ok {
		c.checks = v.checks(false)
		for i, name := range c.checks.neverCalls {
			if places := c.names(name); len(places) > 0 {
				v.child("never_calls").at(i).fail("%s is never to be called, and the case names it in %s", quote(name), strings.Join(places, ", "))
			}
		}
	}
	if !r.hasChecks {
		n.fail(`the case checks nothing: add "checks" to a turn or to the case`)
	}

	c.doc = maps.Clone(n.v.(map[string]any))
	for _, key := range []string{"title", "tags", "from"} {
		delete(c.doc, key)
	}
}

// at is item i of a list that has one.
func (n node) at(i int) node { return n.step(item(i), nil) }

func (n node) history() (out []historyItem) {
	items := n.items()
	for i, n := range items {
		var h historyItem
		if user, ok := n.get("user"); ok {
			n.fields("user")
			h.user = user.text()
			if i == len(items)-1 {
				n.fail("the history must end with the assistant: the first turn is the person's next message")
			}
			out = append(out, h)
			continue
		}
		n.fields("assistant", "calls")
		text, hasText := n.get("assistant")
		if hasText {
			h.assistant = text.text()
		}
		calls, hasCalls := n.get("calls")
		if hasCalls {
			for _, n := range calls.items() {
				n.fields("tool", "args", "result", "error")
				var c historyCall
				if tool, ok := n.need("tool"); ok {
					c.tool = tool.text()
				}
				if args, ok := n.need("args"); ok {
					c.args = args.object()
				}
				n.outcome(&c.answer)
				h.calls = append(h.calls, c)
			}
		}
		if _, isObject := n.v.(map[string]any); isObject && !hasText && !hasCalls {
			n.fail(`must have "user", or "assistant", "calls" or both`)
		}
		out = append(out, h)
	}
	return out
}

// outcome reads "result" or "error", exactly one of them.
func (n node) outcome(a *answer) {
	if _, isObject := n.v.(map[string]any); !isObject {
		return
	}
	result, hasResult := n.get("result")
	failure, hasError := n.get("error")
	if hasResult == hasError {
		n.fail(`must have "result" or "error", and not both`)
		return
	}
	a.result = result.v
	if hasError {
		a.failure = failure.text()
	}
}

func (n node) answers(tool string) (out []answer) {
	always := false // an answer before this one takes every call
	for _, n := range n.items() {
		n.fields("args", "result", "error", "once")
		if always {
			n.fail(`is never used: an answer before it takes every call (no "args" and no "once")`)
		}
		a := answer{args: n.args(tool), once: n.flag("once")}
		n.outcome(&a)
		// No "args", or {}: both match every call.
		if args, given := n.get("args"); !a.once && len(a.args) == 0 && (!given || args.v != nil) {
			always = true
		}
		out = append(out, a)
	}
	return out
}

func (n node) turn(values *promptValues, first, last bool) (t turn) {
	n.fields("user", "values", "approvals", "checks")
	if user, ok := n.need("user"); ok {
		t.user = user.text()
	}
	given, ok := n.get("values")
	if ok {
		t.values = values.read(given)
	}
	if first || ok {
		values.check(n)
	}
	if a, ok := n.get("approvals"); ok {
		t.approvals = map[string]decision{}
		a.each(func(tool string, n node) {
			if reason := n.r.agent.refuse(tool, false); reason != "" {
				n.fail("%s", reason)
			} else if !n.r.agent.approvable(tool) {
				n.fail("the tool never waits for approval")
			}
			t.approvals[tool] = n.decision()
		})
	}
	v, ok := n.get("checks")
	if !ok {
		return t
	}
	t.checks = v.checks(true)
	for i, name := range t.checks.neverCalls {
		if _, decided := t.approvals[name]; decided {
			v.child("never_calls").at(i).fail("%s has a decision under \"approvals\" of this turn, and is never to be called", quote(name))
		}
	}
	waits, ok := v.get("waits_for")
	if !ok {
		return t
	}
	if !last {
		waits.fail("only the last turn can wait for approval: no message is sent while the agent waits")
	}
	for _, key := range []string{"answer_has", "answer_lacks", "output"} {
		if c, ok := v.get(key); ok {
			c.fail(`cannot stand beside "waits_for": there is no answer yet`)
		}
	}
	for i, c := range t.checks.waitsFor {
		if _, decided := t.approvals[c.tool]; decided {
			waits.at(i).fail("%s has a decision under \"approvals\" of this turn, so it does not wait", quote(c.tool))
		}
	}
	return t
}

func (n node) decision() decision {
	if n.v == "approve" || n.v == "deny" {
		return decision{approve: n.v == "approve"}
	}
	m, _ := n.v.(map[string]any)
	if _, ok := m["deny"]; !ok || len(m) != 1 {
		n.fail(`must be "approve", "deny" or {"deny": "the reason"}`)
		return decision{}
	}
	return decision{reason: n.child("deny").text()}
}

// checks reads the checks of a turn, or of the whole case.
func (n node) checks(ofTurn bool) *checks {
	n.r.hasChecks = true
	c := &checks{}
	n.fields("answer_has", "answer_lacks", "output", "calls", "never_calls", "waits_for", "go")
	if m, ok := n.v.(map[string]any); ok && len(m) == 0 {
		n.filled()
	}
	list := func(key string) (out []string) {
		if v, ok := n.get(key); ok {
			out = v.texts()
		}
		return out
	}
	c.answerHas, c.answerLacks = list("answer_has"), list("answer_lacks")
	for _, key := range []string{"output", "waits_for"} {
		if v, ok := n.get(key); ok && !ofTurn {
			v.fail("looks at one turn: move it into the checks of that turn")
		}
	}
	if v, ok := n.get("output"); ok {
		c.output = v.object()
		v.seal().noEmpty()
		if schema, ok := n.r.agent.output(); !ok {
			v.fail("the agent offers no typed answer: it has no weft.Output, or a weft.ToolSource, which replaces all its tools, leaves it out")
		} else {
			v.seal().declared("the agent's output", []any{schema})
		}
	}
	if v, ok := n.get("calls"); ok {
		c.calls = v.calls(true)
	}
	if v, ok := n.get("never_calls"); ok {
		for _, tool := range v.items() {
			c.neverCalls = append(c.neverCalls, tool.tool())
		}
	}
	if v, ok := n.get("waits_for"); ok {
		c.waitsFor = v.calls(false)
	}
	for i, name := range c.neverCalls {
		same := func(c call) bool { return c.tool == name }
		if name != "" && (slices.ContainsFunc(c.calls, same) || slices.ContainsFunc(c.waitsFor, same)) {
			n.child("never_calls").at(i).fail(`%s stands in "calls" or "waits_for" beside it, and is never to be called`, quote(name))
		}
	}
	c.goChecks = list("go")
	for i, name := range c.goChecks {
		n.r.named[name] = true
		if strings.TrimSpace(name) != "" && !slices.Contains(n.r.goChecks, name) {
			n.child("go").at(i).fail("no Check %s is registered; %s", quote(name), choice(slices.Clone(n.r.goChecks)))
		}
	}
	return c
}

// noEmpty refuses an empty object at any depth of "output": it would match
// every other.
func (n node) noEmpty() {
	switch v := n.v.(type) {
	case []any:
		for i, e := range v {
			n.step(item(i), e).noEmpty()
		}
	case map[string]any:
		if len(v) == 0 {
			n.fail("an empty object is refused here: fill it in or leave it out")
		}
		for _, key := range slices.Sorted(maps.Keys(v)) {
			n.child(key).noEmpty()
		}
	}
}

// calls reads the entries of "calls", or of "waits_for", which count
// nothing.
func (n node) calls(counted bool) (out []call) {
	for _, n := range n.items() {
		c := call{times: 1}
		if counted {
			n.fields("tool", "args", "times")
		} else {
			n.fields("tool", "args")
		}
		if tool, ok := n.need("tool"); ok {
			c.tool = tool.tool()
		}
		c.args = n.args(c.tool)
		if times, ok := n.get("times"); ok && counted {
			c.times = times.times()
		}
		out = append(out, c)
	}
	return out
}

func (n node) times() int {
	if n.v == "any" {
		return anyTimes
	}
	number, _ := n.v.(json.Number)
	times, err := strconv.ParseUint(string(number), 10, 31)
	if err != nil {
		n.fail(`must be a whole number such as 2, or "any"`)
	}
	return int(times)
}

// promptValues follows the values of the prompt from turn to turn.
type promptValues struct {
	set    map[string]any
	broken bool   // one can be no value, which was said
	said   string // the last refusal, not repeated for each turn
}

// read reads a "values" object over those set before; null clears one, so
// that its default counts again.
func (p *promptValues) read(n node) map[string]any {
	values := n.object()
	prompt := n.r.agent.root.Prompt
	if len(values) > 0 && prompt == nil {
		n.fail("the agent has no prompt file, so it takes no values")
		return values
	}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		given := n.seal().child(name)
		var known []string
		for _, v := range prompt.Values() {
			known = append(known, v.Name)
		}
		if !slices.Contains(known, name) {
			given.fail("the prompt does not declare the value on this line; %s", choice(known))
			continue
		}
		switch given.v.(type) {
		case map[string]any, []any:
			given.fail("the value on this line must be a text, a number, true, false or null")
			p.broken = true
		case nil:
			delete(p.set, name)
		default:
			p.set[name] = given.v
		}
	}
	return values
}

// check holds the values set now against the agent's prompt, at the turn
// n. The names in Render's error are declared ones.
func (p *promptValues) check(n node) {
	prompt := n.r.agent.root.Prompt
	if p.broken || prompt == nil {
		return
	}
	reason := ""
	if _, err := prompt.Render(p.set); err != nil {
		// Render speaks of Go's types.
		reason = strings.ReplaceAll(strings.TrimPrefix(err.Error(), "prompt: "), "got json.Number", "got a number")
	}
	if reason != "" && reason != p.said {
		n.fail("the prompt cannot take the values of this turn: %s", reason)
	}
	p.said = reason
}
