// Package anthropic is the weft adapter for the Anthropic Messages
// API, wrapping the official anthropic-sdk-go. weft never owns the
// HTTP: every request goes through the SDK's client, and the SDK's
// stream type is the contract.
//
// Mapping highlights (ADR 0013 has the full tables):
//
//   - weft's batched RoleTool message is already Anthropic's shape: one
//     user message with N tool_result blocks.
//   - Streamed input_json_delta argument fragments surface live as
//     ModelToolCallDelta progress; the assembled call is emitted whole
//     before ModelFinish.
//   - Empty content the API rejects never reaches the wire: an empty
//     tool result travels as "(empty tool output)", a user message
//     with no sendable parts as "(empty message)", and an assistant
//     message with nothing sendable is skipped. Tool-call arguments
//     that are not a JSON object go back as {}.
//   - A message cut by the model's context window
//     (model_context_window_exceeded) finishes StopMaxTokens, like
//     max_tokens. A refused message keeps its text, and its tool calls
//     are left out: a classifier stopped it part-way. Both keep the
//     vendor's word on ModelFinish.Raw.
//   - Reasoning round-trips as thinking blocks with their signature,
//     which the adapter tags with its provider id ("anthropic"); a
//     ReasoningPart that is unsigned, or whose signature is tagged
//     with another provider (a transcript from another model), is
//     dropped rather than failing the call. An untagged signature (a
//     transcript from before the tag) is sent.
//   - Newer Claude models tie a thinking block to the system prompt, the
//     tools and the messages before it, and refuse a request where one
//     of them changed since (a new prompt after a deploy, a trimmed
//     history). The adapter then sends the request again and asks the
//     API to drop the thinking it can no longer use; where it cannot ask
//     (thinking off, a proxy that strips the beta header, a platform
//     that does not take the beta), it leaves that thinking out. The run
//     goes on without that reasoning, which can cost quality and a prompt
//     cache write; one warning per Model is logged. The Model remembers
//     what it learned, so a changed conversation is refused once per
//     process, not on every call. One exception: where the setting is
//     refused and two processes take turns on one conversation, most
//     calls can be refused first. To get the API's error instead, set
//     thinking.block_binding yourself with ExtraBody and its beta header
//     with ExtraHeaders.
//   - SequentialTools sets tool_choice.auto with
//     disable_parallel_tool_use.
//   - ModelRequest.Thinking (weft.Thinking, at the agent or the run):
//     Off disables explicitly, a Budget pins budget_tokens, a bare
//     level sends adaptive (ADR 0013 amendment 9); unset sends nothing.
//   - max_tokens is required by the API; the adapter defaults it to
//     4096 when the request's RequestParams.MaxTokens is not positive.
//   - ModelRequest.Params (weft.Params, at the agent or the run) sets
//     temperature, top_p and stop_sequences; the adapter has no
//     construction defaults for them. The Messages API has no seed: a
//     RequestParams.Seed is dropped — seed is a determinism hint on
//     every provider, not a contract (ADR 0013's 2026-09-22
//     amendment). TopK stays out for the same reason it is out
//     everywhere: no other provider has it in Chat Completions.
//
// Combinations the provider refuses (a thinking budget at or above
// max_tokens, a temperature beside thinking, a knob a model does not
// take) are sent as given: neither weft nor the adapter validates the
// provider's rules. The provider's 400 comes back as the run's error —
// a *core.RunError wrapping the SDK's error, mw.HTTPStatus 400,
// error.type model_error, not retried (mw.Retryable is false). An
// empty stream (no content and no message_stop) is an error wrapping
// io.ErrUnexpectedEOF, never an empty answer.
//
// Retry stance: transport retries (429, 5xx, net.Error) belong to the
// SDK via MaxRetries; the weft loop never retries a model call, and
// logic retries are model-seam middleware.
//
// Vertex/Bedrock clients compose through Client(c).
package anthropic
