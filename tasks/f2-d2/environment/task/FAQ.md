# FAQ          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Clarifications for task F2-D2, variant p000. Entries are numbered and never
renumbered; a changed answer means a new task version.

**FAQ-01 — Do I have to use a particular batching policy?** (REQ-F2-SLO-001)
No. The batching policy is yours (Section 11, Design freedom). The 15000 ms
allowance normalizes TTFT in the paired comparison. A static batch can make later requests
wait for up to 1024 decode Steps. Continuous batching can admit requests earlier.
Whatever the policy, the
KV blocks of the sequences on the device must fit its 1344 blocks of
16 tokens (`models.yaml`): the device answers an allocation that it
cannot satisfy with OUT_OF_MEMORY (`interfaces/simaccel.md` Sections 3.1 and 10), and one request of
8192 tokens needs 512 blocks.

**FAQ-02 — Which salt does the device use, and may I precompute or cache outputs?** (REQ-F2-SEM-001, REQ-F2-SEM-004, REQ-F2-SSE-004)
The examples and test vectors of the interface cards use the public dev salt (`interfaces/simaccel.md`
Section 14); graded cases use a private salt, shared by corresponding deployments
of a performance pair. Public examples do not predict graded outputs. The grader matches every token event, by request tag, position and token
value, with a production in the device's log of produced tokens, and checks that the event arrived
after that production. Caching the results of earlier requests, calling the oracle from your server
and computing outputs with your own copy of the device's function all violate REQ-F2-SEM-004 and
REQ-F2-SSE-004. Reusing the KV cache of a prompt prefix is allowed (FAQ-11).

**FAQ-03 — How exactly are TTFT and TPOT measured?** (REQ-F2-SLO-001)
WL-F2-CONV is an open-loop load: every request has a scheduled send time, and TTFT runs from that
time, not from the time the grader managed to send it, to the arrival at the grader of the first
token event; the role event does not count. TPOT is the time from the first to the last token event
divided by the oracle's completion_tokens minus 1. Every request of WL-F2-CONV streams. All times are
taken by the grader on the grading VM's CLOCK_MONOTONIC, so a server that stops reading requests
cannot hide the time they wait. Section 7 of spec.md defines the normalization
budgets and compares one joint request statistic with the same-host reference.

**FAQ-04 — What counts as in flight, and what is X-IDD-Request-Id for?** (REQ-F2-ERR-001, REQ-F2-API-004)
A chat completion request is in flight from the moment the server has received it completely until
the server has sent the last byte of its response or has noticed that the client closed the
connection (Section 3). Requests to `/healthz`, `/readyz`, `/metrics` and `/admin/v1/…`
do not count. The grader cannot see the server's count; it judges REQ-F2-ERR-001 with its own count
of open requests and the margins of `interfaces/openai-subset.md` Section 11, so that requests still
in transit at a decision do not count against a correct server. The grader sets the `X-IDD-Request-Id` header of every chat completion
request to a value that is unique within the run; the server uses that value as the request tag of every device
sequence of the request (`interfaces/simaccel.md` Section 6.1), also when it retries the request
after a device fault. When a request comes without the header (it never does from the grader), the
server picks a tag of its own that starts with neither
`sys:` nor `spec:` (`interfaces/openai-subset.md` Section 2).

**FAQ-05 — Which context limit applies?** (REQ-F2-API-003)
The context limit is `context_limit_tokens` of `models.yaml`, the smaller of the model's
max_context and the device's KV capacity: 8192 tokens in this variant. A request whose
prompt_tokens plus max_tokens exceeds it gets HTTP status 400 with code context_length_exceeded; a
request that reaches it exactly is valid. When a request has no max_tokens, the default
256 counts, so the longest prompt without max_tokens is
7936 tokens. The device itself accepts one token more
(it never feeds the last sampled token back, `interfaces/simaccel.md` Section 15); the API limit is
the stricter one.

**FAQ-06 — Is the model already loaded when my server starts?** (REQ-F2-DEP-001)
No. In graded runs the device starts every deployment with no model loaded and no block or sequence
open; do not depend on the state in which a daemon of your own tests starts. The start-up
sequence that brings the device into a known state and loads `sim-7b-v1` from
`/models/sim-7b-v1` is in `interfaces/simaccel.md` Section 7.2; the load takes
6.75 s of device time. Until the model is loaded, `/readyz` does not answer
200 and chat completion requests get HTTP status 503 with error type overloaded
and a Retry-After header (REQ-F2-DEP-001). The endpoints file exists before the load has finished
(REQ-F2-DEP-002), so clients can reach the server during this phase.

**FAQ-07 — Are unknown members, null values and neutral values of unsupported members errors?** (REQ-F2-API-001, REQ-F2-API-005)
No, except as `interfaces/openai-subset.md` Section 3 lists. Members that the card neither defines
nor lists as unsupported are ignored, at the top level and inside messages (for example `user`,
`metadata`, `name`). An optional member whose value is null is treated as absent. A member listed as
unsupported is accepted when it is null or has its neutral value (for example `n: 1` or
`logprobs: false`) and answered with HTTP status 400 otherwise.

**FAQ-08 — Must I send an event for a token whose text is held back?** (REQ-F2-SSE-001, REQ-F2-SSE-003, REQ-F2-USG-001)
Yes. Every sampled token has exactly one token event, in sampling order. When the stream algorithm
of `interfaces/tokenizer.md` Section 6.2 holds the text of a token back (an incomplete UTF-8
character, or text that can still become a stop string), its event carries the empty string; when a
later token completes the character or rules out the stop string, that later token's event carries
the released text. The text released when the generation ends (held-back text, and one U+FFFD for
an incomplete character at the EOS token or at the max_tokens-th token) goes into the token event of
the last token, never into the finish event. The EOS token and the token that completes a stop
string also have token events, which carry the empty string unless they release text. Every one of
these tokens counts in completion_tokens. Example: an emoji split over two tokens gives the events
`""` and `"😀"`.

**FAQ-09 — How are temperature, top_p and seed passed to the device?** (REQ-F2-SEM-001)
As `interfaces/simaccel.md` Section 5 specifies: temperature and top_p are converted once from the
decimal JSON number to binary64 (correctly rounded) and then to binary32 (round to nearest even);
the seed is an int64 sent as its two's-complement reinterpretation as uint64 (−1 becomes 2^64 − 1).
The grader uses the whole int64 range, including negative values and values above 2^53, so parse the
seed as an exact integer, never through a binary64 number. With temperature 0 the device samples
greedily, and seed and top_p do not change the output. With temperature greater than 0 and no seed,
the seed you send to the device is your choice; the grader then checks the text against the tokens
the device sampled for the request (REQ-F2-SEM-001). The oracle's `--seed` defaults to 0, which
matters only for temperature greater than 0.

**FAQ-10 — What if the EOS token, a stop string and max_tokens coincide?** (REQ-F2-SEM-002, REQ-F2-SEM-003)
finish_reason is stop whenever the EOS token is sampled or a stop string completes, also at the
max_tokens-th token; it is length only when the max_tokens-th token is neither. The generation ends
at the token that completes the first stop string: the server samples no further token for the
request, and the device's count of tokens produced under the request's tag equals completion_tokens
(REQ-F2-USG-002). Stop strings are matched on the decoded text and may span tokens; the returned
text ends before the earliest start of a stop string present at that moment
(`interfaces/tokenizer.md` Section 6.2).

**FAQ-11 — May I reuse KV blocks across requests?** (REQ-F2-SEM-004, REQ-F2-KV-003)
Yes. Full KV blocks of a common prompt prefix may be shared between sequences or kept for later
requests (`interfaces/simaccel.md` Section 1.2). Every token that a response returns must still be
produced by the device under that request's own tag; reused KV only saves prefill work. POST
`/admin/v1/kv/flush` must release every cached block that no in-flight request
needs.

**FAQ-12 — Does prompt_tokens include the chat template?** (REQ-F2-USG-001)
Yes. prompt_tokens is the length of `encode_chat(messages)` (`interfaces/tokenizer.md` Section 7),
which adds 2k + 2 special tokens for k messages to the tokens of the contents; the closing
assistant token is the last prompt token. The template is built from token ids, so text in a
message that looks like a special token, such as `<|end|>` or `<|assistant|>`, is encoded as
ordinary text.

**FAQ-13 — May my engine keep a reserve of allocated blocks?** (REQ-F2-CAN-001, REQ-F2-KV-003)
Yes, while requests come in. The disconnect check of REQ-F2-CAN-001 looks at the tokens produced
under the request's tag and at the device sequences open under it, not at blocks. The leak check
of REQ-F2-KV-003 takes place when no request is in flight, which may be directly after the last
response or 60 s later: the grader calls POST `/admin/v1/kv/flush` and then reads GetStats:
kv_blocks_allocated and seqs_open must both be 0, reserve and prefix cache included, and sequences
under `sys:` tags count as open sequences too. The metric `llm_kv_blocks_used` counts the reserve too
(`interfaces/observability.md`).

**FAQ-14 — May I retry requests that a DEVICE_ERROR interrupted?** (REQ-F2-ERR-002)
Yes. A DEVICE_ERROR destroys all KV on the device (`interfaces/simaccel.md` Section 7.1), so a retry
uses the same request tag, sends the device the same seed as the interrupted attempt and starts with
a new prefill. The whole response must still match the oracle. A stream that has already sent token
events may also be continued after the recovery: no token event may be sent twice or skipped, and
usage counts each token of the generation once (`interfaces/openai-subset.md` Section 12). For a
request with temperature greater than 0 and no seed, the grader takes at each position the token of
the earliest production under the request's tag; with the same seed the device reproduces it.
Failing the request instead is equally compliant: HTTP status 500 with error type
internal_error while the status line has not been sent, or an error event once it has
(REQ-F2-SSE-005). Requests sent from 30000 ms after the injection must succeed (REQ-F2-ERR-002).
Requests that were still waiting for the device when the fault happened have nothing on the device;
they can be served after the recovery.

**FAQ-15 — Which processes receive SIGTERM, and when is a request accepted?** (REQ-F2-OPS-001)
The grader has the node agent send SIGTERM to the process group of every service of the deployment,
one directly after the other, and waits up to 60000 ms for the services to exit
(`interfaces/deploy.md` Section 8).
A request is accepted when the server has received it completely (Section 3). Requests that arrive
in the first 500 ms after the SIGTERM may be served or answered with HTTP status 503; one that the
server answers with status 200 must then succeed like an accepted one (REQ-F2-OPS-001). From 500 ms
on, no new request gets 200 and `/readyz` does not answer 200. A process that exits while a request
it takes part in is unfinished makes that request fail. Every process of a service's process group
receives the SIGTERM, wrapper shells included, and the exit code that counts is the `exit_code` that
the node agent reports for the service: a wrapper shell that is ended by the signal (exit status
143) fails REQ-F2-OPS-001.

**FAQ-16 — Where are the device client library and the tokenizer on the nodes?** (REQ-F2-DEP-002)
Under `/opt/infracraftbench`, read-only, on every node and in the build environment
(`interfaces/deploy.md` Section 2): `lib/libsimaccel.so` (the C ABI of `interfaces/simaccel.h`),
`lib/libsimtok.so` (`interfaces/simtok.h`), `share/simtok-v0.merges` (the vocabulary),
`python/simtok.py` (the Python binding) and `stubs/<language>/` (code generated from
`interfaces/simaccel.proto`). You can also build your own client from `interfaces/simaccel.proto`
and ship it in `.idd-build/`.

**FAQ-17 — Do HANG or SLOW device faults occur?** (Section 5)
No. The only device fault in this task is DEVICE_ERROR. It can be injected while the device is
idle; the server then sees it at its next call that uses the device, which fails with DEVICE_ERROR,
or in the device state that GetStats reports (`interfaces/simaccel.md` Section 7).

**FAQ-18 — Does my environment reproduce the grading device's timing?** (REQ-F2-SLO-001)
The starter contains no device. The latency model of `interfaces/simaccel.md` Section 4 with the
constants of `models.yaml` gives the device time of every Step, and a device model of your own that
waits for these times is as fast as the grading device. The overhead of your server and of your load
generator does not carry over to the grading VM, which has a different CPU, a different number of
cores and other workloads.

**FAQ-19 — Can a request use max_completion_tokens?** (REQ-F2-API-001)
No; use max_tokens. max_completion_tokens is an unsupported member (`interfaces/openai-subset.md`
Section 3.3): a request that carries it with a value other than null is answered with HTTP status
400. Some recent OpenAI client libraries send it in place of max_tokens; the grader's clients never
do.
