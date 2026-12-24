package core_test

import (
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/wefttest"
)

// identified is a model with an identity of its own.
type identified struct {
	core.Model
	info core.ModelInfo
}

func (m identified) Info() core.ModelInfo { return m.info }

// StepRecord.Answered names the model that answered: the run's model
// when nothing else answered, the backup under mw.Fallback when the
// primary failed.
func TestStepRecordAnsweredNamesTheAnsweringModel(t *testing.T) {
	primary := core.ModelInfo{Provider: "openai", Name: "gpt-x"}
	backup := core.ModelInfo{Provider: "anthropic", Name: "claude-y"}

	res, err := core.New(identified{wefttest.Script(wefttest.Say("hi")), primary}).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Steps[0].Answered != primary {
		t.Fatalf("plain: %+v %v", res, err)
	}
	agt := core.New(identified{wefttest.Script(wefttest.Fail(errors.New("503"))), primary},
		core.WrapModel(mw.Fallback(identified{wefttest.Script(wefttest.Say("hi")), backup})))
	res, err = agt.Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Steps[0].Answered != backup {
		t.Fatalf("fallback: answered %+v, err %v", res.Steps[0].Answered, err)
	}
}
