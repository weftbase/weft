// Package sentinel gives an internal package's sentinel errors public
// names in the package that exports them, under that package's own
// message prefix ("thread: …"), with errors.Is matching both ways round:
// an error that wraps the internal sentinel is the public one, and the
// public one is the internal one.
package sentinel

// Error is a sentinel error of an internal package that a public package
// re-exports (Error.Alias).
type Error struct {
	msg  string
	wrap error
}

// New returns a sentinel with message msg.
func New(msg string) *Error { return &Error{msg: msg} }

// Wrap returns a sentinel with message msg that also matches inner.
func Wrap(msg string, inner error) *Error { return &Error{msg: msg, wrap: inner} }

func (e *Error) Error() string { return e.msg }

// Unwrap returns the error e also matches, if any.
func (e *Error) Unwrap() error { return e.wrap }

// Is reports target as an alias of e, so errors.Is(err, alias) holds for
// every err that wraps e.
func (e *Error) Is(target error) bool {
	a, ok := target.(*Alias)
	if !ok {
		return false
	}
	for _, o := range a.of {
		if o == e {
			return true
		}
	}
	return false
}

// Alias is a public name of one or more sentinel Errors under another
// message, in the classes it is given.
type Alias struct {
	msg     string
	of      []*Error
	classes []error
}

// Alias returns e's public name, reading msg.
func (e *Error) Alias(msg string) *Alias { return &Alias{msg: msg, of: []*Error{e}} }

func (a *Alias) Error() string { return a.msg }

// Unwrap returns the sentinels a names and its classes, so
// errors.Is(a, sentinel) and errors.Is(a, class) hold.
func (a *Alias) Unwrap() []error {
	out := make([]error, 0, len(a.of)+len(a.classes))
	for _, o := range a.of {
		out = append(out, o)
	}
	return append(out, a.classes...)
}

// AliasOf is err's Alias reading msg. err must be an *Error (New, Wrap):
// a public package declares its sentinels as plain error values, so this
// package's type stays out of its API, and the package that re-exports
// one names it through AliasOf. Another error panics: it is a
// programming error caught at package init.
func AliasOf(err error, msg string) *Alias {
	return (&Alias{msg: msg}).Or(err)
}

// Or is a with err named too: one public name for two sentinels that
// mean the same to its callers, each matching it. err must be an *Error,
// as for AliasOf.
func (a *Alias) Or(err error) *Alias {
	e, ok := err.(*Error)
	if !ok {
		panic("sentinel: an alias of an error New or Wrap did not make")
	}
	return &Alias{msg: a.msg, of: append(a.of[:len(a.of):len(a.of)], e), classes: a.classes}
}

// In is a in class too: errors.Is(a, class) holds. An error that wraps
// one of a's sentinels does not match class by this: the package that
// exports a classes such errors where it returns them.
func (a *Alias) In(class error) *Alias {
	return &Alias{msg: a.msg, of: a.of, classes: append(a.classes[:len(a.classes):len(a.classes)], class)}
}
