package thread_test

import (
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A Definition is a value: Define names an agent and checks the
// options, with no store and no I/O.
func ExampleDefine() {
	model := wefttest.Script(wefttest.Say("Hi!"))
	def, err := thread.Define("support", core.New(model, core.Instructions("Be brief.")))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(def.Name())
	// Output: support
}

// A renamed definition keeps serving sessions recorded under its old
// name, and a session the 0.26 line created recorded its agent's core.Name.
func ExampleAliases() {
	agent := core.New(wefttest.Script(), core.Name("support-bot"))
	def, err := thread.Define("support", agent, thread.Aliases("support-bot"))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(def.Name())

	_, err = thread.Define("support", agent, thread.Aliases("support"))
	fmt.Println(err)
	// Output:
	// support
	// thread: define "support": Aliases: "support" is already a name of this definition
}
