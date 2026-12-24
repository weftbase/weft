package prompt_test

import (
	"context"
	"embed"
	"fmt"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/wefttest"
)

//go:embed testdata/support.md
var prompts embed.FS

// A prompt file, rendered into the instructions of one run.
func Example() {
	p, err := prompt.Load(prompts, "testdata/support.md")
	if err != nil {
		fmt.Println(err)
		return
	}
	text, err := p.Render(map[string]any{"customer": "Acme", "vip": true})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(text)

	agent := weft.New(wefttest.Script(wefttest.Say("It ships today.")))
	res, err := agent.Generate(context.Background(),
		weft.Instructions(text), weft.Prompt("Where is my order?"))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("--", res.Text())
	// Output:
	// You help Acme. Be friendly and short.
	// This customer may ask for a refund without a manager.
	// -- It ships today.
}

// A mistake in a file is found when the file is read.
func ExampleParse() {
	_, err := prompt.Parse("support", []byte("---\nvalues:\n  customer: string\n---\nYou help\n{{customer}}."))
	fmt.Println(err)
	// Output:
	// prompt: support:6: write {{.customer}}, with a dot
}

// Values lists what a caller has to bring.
func ExamplePrompt_Values() {
	p, err := prompt.Load(prompts, "testdata/support.md")
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, v := range p.Values() {
		fmt.Println(v.Name, v.Type, "required:", v.Default == nil)
	}
	// Output:
	// customer string required: true
	// tone string required: false
	// vip boolean required: false
}

// Check looks at one value without rendering the text.
func ExampleValue_Check() {
	p, err := prompt.Load(prompts, "testdata/support.md")
	if err != nil {
		fmt.Println(err)
		return
	}
	vip := p.Values()[2]
	fmt.Println(vip.Check(true))
	fmt.Println(vip.Check("yes"))
	// Output:
	// <nil>
	// value "vip" must be a boolean, got string
}
