// Package google is the weft adapter for the Gemini API via the
// official google.golang.org/genai SDK. weft never owns the HTTP: every
// request goes through the SDK's client, and the SDK's stream iterator
// is the contract.
//
// Mapping highlights (ADR 0013 has the full tables):
//
//   - Tool definitions become function declarations from Schema.
//     Thought signatures round-trip as reasoning: surfaced from
//     whichever part carries them, sent back on the first function
//     call of a tool turn (where the API validates them) or on a
//     thought part otherwise; unsigned reasoning is dropped. A call
//     another model made has none: for Gemini 3 and later, which refuse
//     that, it goes with the word Google documents for such calls.
//   - FilePart becomes inline data (base64) or a file URI.
//   - Function calls arrive whole; the adapter prefers the call id the
//     API populates and synthesises call_<i> per step when absent,
//     matching responses by position (the API matches by name and
//     order).
//   - SequentialTools has no Gemini switch: function-calling config
//     stays AUTO and the adapter's conformance run declares the
//     sequential cap false — a documented gap, not a silent one.
//   - ModelRequest.Thinking maps onto thinkingConfig: Off zeroes the
//     budget (Gemini's off switch), a Budget pins it, a bare level
//     maps to thinkingLevel — and asks for thought summaries back so
//     reasoning streams (ADR 0013 amendment 9).
//
// Combinations the provider refuses (a thinking budget at or above
// max_tokens, a temperature beside thinking, a knob a model does not
// take) are sent as given: neither weft nor the adapter validates the
// provider's rules. The provider's 400 comes back as the run's error —
// a *core.RunError wrapping the SDK's error, mw.HTTPStatus 400,
// error.type model_error, not retried (mw.Retryable is false). A
// stream that ends with neither a finish reason nor a block reason was
// cut: it is an error wrapping io.ErrUnexpectedEOF, whatever text had
// arrived.
//
// STOP is Gemini's one normal end. A message that ended for another
// reason than STOP or MAX_TOKENS (SAFETY, MALFORMED_FUNCTION_CALL, …)
// was abandoned: its text is kept, its function calls are left out, and
// the reason rides ModelFinish.Raw.
//
// The SDK decodes a call's arguments to float64: an integer above 2^53
// reaches the tool rounded. Pass large ids as strings.
//
// Retry stance: transport retries (429, 5xx, connection errors) belong
// to the SDK via MaxRetries (off unless asked); the weft loop never
// retries a model call, and logic retries are model-seam middleware.
//
// Vertex AI and Bedrock-style setups compose through Client(c) with
// their own genai.Client. Grounding, search, and code-execution tools
// are not wrapped here.
package google
