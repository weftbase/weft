package core

import (
	"fmt"
	"math"
)

// The one rule for option values (the package doc states it): 0 means
// the default; a negative or out-of-range value is refused where the
// option is consumed — a panic in a call that returns no error (New,
// Tool, an option constructor), an error wrapping ErrInvalidRunOption
// in one that does (a run's Generate or Stream), before any model call.
// Nothing is silently ignored.

// refuse panics with an option value's refusal.
func refuse(err error) { panic("weft: " + err.Error()) }

// refuseValue panics for a value an option constructor cannot take.
func refuseValue(format string, args ...any) { refuse(fmt.Errorf(format, args...)) }

// refuseOption is how an option accepted by both New and a run refuses
// a value: at New a panic, per run the run's error (refuseRun).
func (c *runConfig) refuseRun(err error) {
	if err != nil {
		c.invalid = append(c.invalid, err)
	}
}

func checkMaxSteps(n int) error {
	if n < 0 {
		return fmt.Errorf("MaxSteps(%d): a step budget cannot be negative; 0 means the default (%d)", n, defaultMaxSteps)
	}
	return nil
}

func checkParallelism(n int) error {
	if n < 0 {
		return fmt.Errorf("Parallelism(%d): a width cannot be negative; 0 means the default (%d)", n, defaultParallelism)
	}
	return nil
}

// checkThinking refuses a level outside the scale and a negative
// budget.
func checkThinking(cfg ThinkingConfig) error {
	if cfg.Level < ThinkUnset || cfg.Level > ThinkHigh {
		return fmt.Errorf("Thinking: Level %d is not a ThinkingLevel (ThinkUnset..ThinkHigh)", cfg.Level)
	}
	if cfg.Budget < 0 {
		return fmt.Errorf("Thinking: Budget %d is negative; 0 means the provider default", cfg.Budget)
	}
	return nil
}

// checkToolChoiceShape refuses a config no tool list can satisfy: an
// unknown mode, a Name under a mode other than Named, Named without a
// Name. What a step's tools can satisfy is checked per step
// (validateToolChoice).
func checkToolChoiceShape(cfg ToolChoiceConfig) error {
	switch cfg.Mode {
	case ToolChoiceNamed:
		if cfg.Name == "" {
			return fmt.Errorf("ToolChoice: mode %q requires a Name", ToolChoiceNamed)
		}
	case ToolChoiceAuto, ToolChoiceAny, ToolChoiceNone:
		if cfg.Name != "" {
			return fmt.Errorf("ToolChoice: Name %q set under mode %q; Name belongs to mode %q", cfg.Name, cfg.Mode, ToolChoiceNamed)
		}
	default:
		return fmt.Errorf("ToolChoice: unknown mode %q", cfg.Mode)
	}
	return nil
}

// validateParams refuses a sampling knob no provider accepts: a
// negative MaxTokens, a negative or NaN Temperature, a TopP outside
// [0, 1]. The adapters disagreed on what to do with one (openai
// forwarded it into an opaque API error, google dropped it silently,
// anthropic folded it to the default), so the loop names it instead.
// Params checks it when consumed, and each step checks it again (a
// PrepareStep function can edit the request's Params).
func validateParams(p RequestParams) error {
	if p.MaxTokens != nil && *p.MaxTokens < 0 {
		return fmt.Errorf("Params: MaxTokens %d is negative; a token budget cannot be", *p.MaxTokens)
	}
	if p.Temperature != nil && (math.IsNaN(*p.Temperature) || *p.Temperature < 0) {
		return fmt.Errorf("Params: Temperature %v is not a temperature (0 or more)", *p.Temperature)
	}
	if p.TopP != nil && (math.IsNaN(*p.TopP) || *p.TopP < 0 || *p.TopP > 1) {
		return fmt.Errorf("Params: TopP %v is outside [0, 1]", *p.TopP)
	}
	return nil
}

// maxAgentNameBytes is the longest agent name: weft/journal's
// MaxAgentNameBytes, the session header's cap.
const maxAgentNameBytes = 64

// checkAgentName is weft/journal's agent-name grammar (ValidAgentName),
// so an agent a session can run is one New accepts: 1 to 64 bytes of
// [A-Za-z0-9._:-], starting with [A-Za-z0-9].
func checkAgentName(name string) error {
	if len(name) > maxAgentNameBytes {
		return fmt.Errorf("Name: %d bytes, over the %d-byte cap", len(name), maxAgentNameBytes)
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		alnum := b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9'
		if i == 0 && !alnum {
			return fmt.Errorf("Name(%q): a name starts with a letter or digit", name)
		}
		if !alnum && b != '.' && b != '_' && b != ':' && b != '-' {
			return fmt.Errorf("Name(%q): byte %q is not one of [A-Za-z0-9._:-]", name, b)
		}
	}
	return nil
}
