// Package openai is the weft adapter for the OpenAI Chat Completions
// API and OpenAI-compatible servers (gateways, local models), wrapping
// the official openai-go SDK. weft never owns the HTTP: every request
// goes through the SDK's client, and the SDK's stream type is the
// contract.
//
// Mapping highlights (ADR 0013 has the full tables):
//
//   - Text deltas pass through as ModelTextDelta; tool-call argument
//     fragments also surface live as ModelToolCallDelta progress while
//     the assembled call is buffered by delta index and emitted whole
//     as a ModelToolCall before ModelFinish — the core's
//     uniform-streaming rent.
//   - Stop reasons map to weft's three; anything unmapped keeps its raw
//     value on ModelFinish.Raw. A message the content filter stopped
//     (content_filter, z.ai's sensitive) keeps its text, and its tool
//     calls are left out: it was never finished.
//   - An answer is whole when the server sends a finish reason, or, for
//     compatible servers that leave it out, the end mark [DONE]. A
//     stream with neither was cut: an error wrapping
//     io.ErrUnexpectedEOF (mw.Retryable is true), whatever had arrived.
//     So is a finish reason that names a failure of the server:
//     network_error (z.ai), insufficient_system_resource and aborted
//     (DeepSeek), error (OpenRouter). Without a finish reason, a call
//     whose arguments are not a whole JSON object is a cut one too.
//   - Tool-call arguments that are not a JSON object go back as {}:
//     servers that decode the string refuse the request otherwise.
//   - A RoleTool message fans out to one OpenAI tool message per
//     result.
//   - Reasoning goes back to the servers that document it as an input,
//     as reasoning_content on the assistant message: DeepSeek and Kimi
//     (moonshot.ai/cn, and Kimi Code at kimi.com and kimi.ai), which
//     refuse a conversation with tools without it, and GLM (z.ai,
//     bigmodel.cn). They are known by the base URL's host; for a gateway
//     in front of one, or an injected Client, pin Dialect(DialectObject).
//     To every other server, OpenAI's own API included, it is not sent:
//     their Chat Completions take none.
//   - Usage.CachedInputTokens and Usage.CacheWriteTokens are the server's
//     prompt_tokens_details.cached_tokens and cache_write_tokens (OpenAI
//     from GPT-5.6 on, OpenRouter, Kimi). Each is a part of InputTokens;
//     in OpenAI's own usage users report that the two overlap, so a cost
//     computed from them must not take their sum off the input unchecked.
//     Qwen's cache_creation_input_tokens is not read.
//   - SequentialTools sets parallel_tool_calls: false.
//   - Params.MaxTokens is sent as max_completion_tokens, and as
//     max_tokens to the servers that document only that name: GLM (z.ai,
//     bigmodel.cn) and DeepSeek, known by the host of the base URL, or of
//     $OPENAI_BASE_URL when BaseURL is not given, also beside an injected
//     Client. Where that guess is wrong, leave MaxTokens unset and send
//     the field with ExtraBody.
//   - ModelRequest.Thinking maps by dialect: reasoning_effort for the
//     official API and unrecognized hosts; a thinking object injected
//     into the request body (per-request SDK middleware) for the known
//     gateway hosts — z.ai, bigmodel.cn, moonshot.ai/cn — whose param
//     the typed params cannot carry. Dialect(...) overrides detection;
//     Off has no effort form and sends nothing there (ADR 0013
//     amendment 9 has the full table).
//
// Combinations the provider refuses (a thinking budget at or above
// max_tokens, a temperature beside thinking, a knob a model does not
// take) are sent as given: neither weft nor the adapter validates the
// provider's rules. The provider's 400 comes back as the run's error —
// a *core.RunError wrapping the SDK's error, mw.HTTPStatus 400,
// error.type model_error, not retried (mw.Retryable is false).
//
// Retry stance: transport retries (429, 5xx, net.Error) belong to the
// SDK via MaxRetries; the weft loop never retries a model call, and
// logic retries are model-seam middleware.
//
// The Responses API (reasoning items, built-in tools) is not wrapped
// here; it would be an openai/responses sub-package. OpenAI's newer
// models take tools there only, so an agent with tools cannot run on
// them with this adapter: GPT-6 Astra (6 to 6.3), GPT-6.1 and 6.2 Sol, GPT-6.1
// Terra. From GPT-5.4 on, the others (GPT-6 Luna among them) take tools
// in Chat Completions only with reasoning off:
//
//	openai.ExtraBody(map[string]any{"reasoning_effort": "none"})
//
// The refusal is a 400, and the error says so (OpenAI's deployment
// checklist and migration guide, read 2026-12-23).
package openai
