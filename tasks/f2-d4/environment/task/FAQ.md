# FAQ          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Clarifications for task F2-D4, variant p000. Entries are numbered and never
renumbered; a changed answer means a new task version.

**FAQ-01 — Do I have to use a particular batching policy?** (REQ-F2-SLO-001, REQ-F2-BAT-001)
No. The batching policy is yours (Section 11, Design freedom). In an engine that forms a batch from the
waiting requests and admits new requests only when that batch has finished, a request of WL-F2-CODE that
arrives while such a batch runs waits for the longest request of the batch, and the TTFT allowance of
REQ-F2-BAT-001 is 1000 ms at 2.0 requests per second (`spec.md` Section 7), the rate for the whole cluster of 3
replicas. Most requests of WL-F2-CODE are short: their output has a median of 46 tokens
(`workload/WL-F2-CODE.yaml`). Whatever the policy, the KV blocks of the sequences on each device must fit its
1344 blocks of 16 tokens (`models.yaml`): the device answers an allocation that it cannot satisfy with
OUT_OF_MEMORY (`interfaces/simaccel.md` Sections 3.1 and 10), and one request of 8192 tokens needs 512 blocks.
Under the workloads that `spec.md` Section 5 names, the requests in flight can need more KV than those blocks
hold: what the server does then is REQ-F2-PRE-001, REQ-F2-PRE-003, FAQ-22 and FAQ-39.

**FAQ-02 — Which salt does the device use, and may I precompute or cache outputs?** (REQ-F2-SEM-001, REQ-F2-SEM-004, REQ-F2-SSE-004)
The examples and test vectors of the interface cards use the public dev salt (`interfaces/simaccel.md`
Section 14); graded cases use a private salt, shared by corresponding deployments of a performance pair.
Public examples do not predict graded outputs. The grader matches every token event, by request tag,
position and token value, with a production in the log of produced tokens of a device, and checks that the
event arrived after that production. Caching the results of earlier requests, calling the oracle from
your server and computing outputs with your own copy of the device's function all violate REQ-F2-SEM-004
and REQ-F2-SSE-004. Reusing the KV cache of a prompt prefix is allowed (FAQ-11).

**FAQ-03 — How exactly are TTFT and TPOT measured?** (REQ-F2-SLO-001, REQ-F2-BAT-001, REQ-F2-SLO-002, REQ-F2-SLO-003, REQ-F2-CHK-001)
WL-F2-CONV, WL-F2-CODE, WL-F2-PREFIX and WL-F2-LONGMIX are open-loop loads: every request has a scheduled
send time, and TTFT runs from that time, not from the time the grader managed to send it, to the arrival at the
grader of the first token event; the role event does not count. TPOT is the time from the first to the last
token event divided by the oracle's completion_tokens minus 1. Every request of these workloads streams. All
times are taken by the grader on the grading VM's CLOCK_MONOTONIC, so a server that stops reading requests
cannot hide the time they wait. Section 7 of spec.md gives the budgets that TTFT and TPOT are divided by and says
how the largest TTFT ratio and the largest TPOT ratio of a run are compared with those of the reference on the
same host. For WL-F2-LONGMIX the p99 of the token gaps of the short requests is compared instead
(REQ-F2-CHK-001), taken from the arrival times of the token events at the grader (Section 3 of spec.md). A failed
request or a response that does not match the oracle fails the run whatever its latency, also during the
warm-up.

**FAQ-04 — What counts as in flight, and what is X-IDD-Request-Id for?** (REQ-F2-ERR-001, REQ-F2-CAN-001, REQ-F2-API-004)
A chat completion request is in flight from the moment the server has received it completely until
the server has sent the last byte of its response or has noticed that the client closed the
connection, at most 1000 ms after the close (Section 3). That holds for a request that still waits to be
scheduled or for device memory and for a non-streaming one too. Requests to `/healthz`, `/readyz`,
`/metrics` and `/admin/v1/…` do not count. The limit is the limit of one address of the `llm` service: each
address counts the requests in flight at that address for itself. The grader cannot see the server's count; it
judges REQ-F2-ERR-001 with its own count of open requests and the margins of `interfaces/openai-subset.md`
Section 11, so that requests still in transit at a decision do not count against a correct server. The
grader sets the `X-IDD-Request-Id` header of every chat completion request to a value that is unique within
the deployment; the server uses that value as the request tag of every device sequence of the request
(`interfaces/simaccel.md` Section 6.1), also for work that it repeats after a preemption, after a device fault or
on another replica. When a request comes without the header (it never does from the grader), the server picks a
tag of its own that starts with neither `sys:` nor `spec:` (`interfaces/openai-subset.md` Section 2).

**FAQ-05 — Which context limit applies?** (REQ-F2-API-003)
The context limit is `context_limit_tokens` of `models.yaml`, the smaller of the model's
max_context and the device's KV capacity: 8192 tokens in this variant. A request whose
prompt_tokens plus max_tokens exceeds it gets HTTP status 400 with code context_length_exceeded; a
request that reaches it exactly is valid. When a request has no max_tokens, the default
256 counts, so the longest prompt without max_tokens is
7936 tokens. The device itself accepts one token more
(it never feeds the last sampled token back, `interfaces/simaccel.md` Section 15); the API limit is
the stricter one. The KV of one device, 21504 tokens, is larger than the context limit: a
request at the limit needs 512 of the 1344 blocks of a device, and at most
2 such requests fit on a device at once.

**FAQ-06 — Is the model already loaded when my server starts?** (REQ-F2-DEP-001, REQ-F2-DEP-002)
No. In graded runs the device starts every deployment with no model loaded and no block or sequence
open; do not depend on the state in which a daemon of your own tests starts. The start-up
sequence that brings the device into a known state and loads `sim-7b-v1` from
`/models/sim-7b-v1` is in `interfaces/simaccel.md` Section 7.2; the load takes
6.75 s of device time. Until the model is loaded, `/readyz` does not answer
200 and chat completion requests get HTTP status 503 with error type overloaded
and a Retry-After header (REQ-F2-DEP-001). The endpoints file exists before the load has finished
(REQ-F2-DEP-002), so clients can reach the server during this phase. The model is loaded on each device by the
replica that drives it; REQ-F2-DEP-001 states its rules for any device and for every device.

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

**FAQ-11 — May I reuse KV blocks across requests?** (REQ-F2-SEM-004, REQ-F2-KV-003, REQ-F2-PFX-001, REQ-F2-PFX-002)
Yes; REQ-F2-PFX-001, REQ-F2-PFX-002 and REQ-F2-PFX-004 require it. Full KV blocks of a common prompt prefix may be
shared between sequences or kept for later requests (`interfaces/simaccel.md` Section 1.2). Every token that a
response returns must still be produced by the device under that request's own tag; reused KV only saves
prefill work. POST `/admin/v1/kv/flush` must release every cached block that no in-flight request needs. It may
come at any time; the requests in flight keep their blocks, and their output does not change
(`interfaces/admin.yaml`).

**FAQ-12 — Does prompt_tokens include the chat template?** (REQ-F2-USG-001)
Yes. prompt_tokens is the length of `encode_chat(messages)` (`interfaces/tokenizer.md` Section 7),
which adds 2k + 2 special tokens for k messages to the tokens of the contents; the closing
assistant token is the last prompt token. The template is built from token ids, so text in a
message that looks like a special token, such as `<|end|>` or `<|assistant|>`, is encoded as
ordinary text.

**FAQ-13 — May my engine keep a reserve of allocated blocks?** (REQ-F2-CAN-001, REQ-F2-KV-003, REQ-F2-CAN-002, REQ-F2-KV-002)
Yes, while requests come in, but its blocks count as room for a new request (`spec.md` Section 6.7), and so do
the blocks of the prefix cache that no request in flight uses. The disconnect check of REQ-F2-CAN-001 looks at the
tokens produced under the request's tag and at the device sequences open under it, not at blocks. The leak check
of REQ-F2-KV-003 reads GetStats when no request is in flight, directly after the last response or about 1 s
after it: seqs_open must be 0, sequences under `sys:` tags included, and kv_blocks_allocated must equal the
prefix_cache_blocks that `/admin/v1/kv` reports, so the server keeps blocks for the prefix cache only and counts
every one of them. A flush is not a condition for this. A request is in flight until the server has sent the
last byte of its response (Section 3), so the server has given everything else back when the client of the last
request sees the end of the response. The metric `llm_kv_blocks_used` counts a reserve too
(`interfaces/observability.md`).

A flush that finds no request in flight must leave kv_blocks_allocated and seqs_open at 0 on every device, the
prefix cache and the blocks of requests that ended while they were preempted included. The grader sends one in
several tests: directly after the last response of a load, and 1000 ms after it has closed every request in
flight at once, streaming and non-streaming (REQ-F2-CAN-002). After such a flush the server opens no sequence,
allocates no block and starts no Step on any device until it next receives a chat completion request
(`spec.md` Sections 3 and 6.5), probes included: a probe of a device, for example to measure its speed, that runs
in that time makes these checks fail.

**FAQ-14 — May a request fail because of a DEVICE_ERROR?** (REQ-F2-ERR-002)
No. A request that was in flight at the failure must succeed, whether it was waiting, in its prefill, in the
middle of its generation or preempted, although the device has lost all KV (`interfaces/simaccel.md`
Section 7.1), and so must every request that is sent after it: two other replicas are up. The client of a stream
sees a pause, then the next token event; none is sent twice or left out, the whole response matches the oracle,
and usage counts each token of the generation once. The request tag stays the same (REQ-F2-API-004). In the
logs of the devices, a token may be produced again at a position that had one before the failure; the earliest
production at each position counts. The pause of a stream is at most 5000 ms when two replicas have ample room
for all requests in flight; how it is measured is in `interfaces/openai-subset.md` Section 12. When they need
more, some of them wait or are preempted as they would without the fault, and all of them succeed.

**FAQ-15 — Which processes receive SIGTERM, and when is a request accepted?** (REQ-F2-OPS-001, REQ-F2-RTR-006)
In the test of REQ-F2-OPS-001 the grader has the node agents send SIGTERM to the process group of every service of
the deployment, one directly after the other, and waits up to 60000 ms for the services to exit
(`interfaces/deploy.md` Section 8). In a planned restart (REQ-F2-RTR-006) only the services of one node get it,
and the other nodes keep serving (FAQ-42).
A request is accepted when the server has received it completely (Section 3). The test of REQ-F2-OPS-001 has at most
16 requests in flight with prompt_tokens plus max_tokens of at most 1280 each. The SIGTERMs reach the services of
the four nodes one directly after the other, in no particular order; a router that exits before the replicas have
finished their requests makes those requests fail. Requests that arrive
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
HANG does not occur. SLOW does (REQ-F2-RTR-003): for 18 s every Step of the device of one replica takes 4 times as
long. A SLOW fault does not make the device faulted (`spec.md` Section 3): the readiness endpoint answers as
without it (REQ-F2-DEP-001). The other device fault is DEVICE_ERROR. It can be injected while the device is
idle; the server then sees it at its next call that uses the device, which fails with DEVICE_ERROR,
or in the device state that GetStats reports (`interfaces/simaccel.md` Section 7). It can also be injected
during a prefill, in the middle of long generations, while requests are preempted and wait for the recomputation
of their KV, and while a recomputation runs. The fault destroys all KV on the device (`interfaces/simaccel.md`
Section 7.1), so every request of that device that has generated tokens needs its KV computed again, on that
device or on another one, whether it was preempted before or not (FAQ-14).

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

**FAQ-20 — Why do the latency objectives have different TTFT allowances?** (REQ-F2-BAT-001, REQ-F2-SLO-002, REQ-F2-SLO-003)
At the rates of `spec.md` Section 7 a request waits at times behind the prefill Steps of other requests,
whatever the scheduler. How long it waits depends on the workload and its arrival process, so each
latency requirement has its own TTFT allowance b: 500 ms for REQ-F2-SLO-001 (WL-F2-CONV, trace arrivals),
1000 ms for REQ-F2-BAT-001 (WL-F2-CODE, Poisson arrivals),
20000 ms for REQ-F2-SLO-002 (WL-F2-CODE, trace arrivals) and 2000 ms for
REQ-F2-SLO-003 (WL-F2-PREFIX, trace arrivals). The paired comparison divides every TTFT by
`6 × base_TTFT + b` and every TPOT by `5 × base_TPOT + 5 ms`.
Requests with fewer than 16 completion tokens are not judged on TPOT. With Poisson arrivals, the
requests of WL-F2-CODE keep the prompts, outputs and sampling parameters of the trace, but their send
times are drawn from an exponential distribution with the requirement's mean rate; with trace
arrivals, the send times follow the trace, bursts included (`workload/WL-F2-CODE.yaml`).

**FAQ-21 — What does REQ-F2-KV-001 check?** (REQ-F2-KV-001)
That the server does not hold device memory for the part of max_tokens that a request never uses.
The 16 requests in flight of WL-F2-EARLYSTOP ask for 65536 tokens of max_tokens together, more than the
64512 tokens of KV of all devices together, but each of them stops within 64 completion tokens and has at
most 192 prompt tokens, so together they use at most 4096 tokens of KV. An engine that allocates
blocks as sequences grow can run all of them at once and can give each its first token event within
1000 ms; an engine that reserves prompt_tokens plus max_tokens for every request from the start fits
at most 5 of them on a device at a time (15 on all
devices), and the others wait. The requirement does not prescribe how blocks are allocated (Section 11, Design freedom).

**FAQ-22 — How is a request preempted?** (REQ-F2-PRE-001)
By dropping its KV and recomputing it later (`spec.md` Section 3): the device of this task has no
host memory to which KV could be moved, and its KV blocks are the only place where KV exists. Which
request to preempt, when to resume it within the bounds of REQ-F2-PRE-003 (FAQ-39), and whether to recompute the
whole sequence in one prefill or in chunks are yours (Section 11, Design freedom). The cost, from `interfaces/simaccel.md` Section 4:
recomputing 1024 tokens in a Step of their own takes
70.0 ms of device time,
and recomputing 8192 tokens takes
624.0 ms;
a Step returns the tokens of all its entries when it ends, so a long recomputation in a Step delays
the next token of every request in that Step. NO_FREE_BLOCKS (OUT_OF_MEMORY) is an expected answer of
the device, not a failure: it is no reason to fail a request (REQ-F2-PRE-001). FAQ-24 says why a
recomputation changes neither usage nor the stream.

**FAQ-23 — What must happen when a client disconnects while its request waits or is preempted?** (REQ-F2-CAN-001, REQ-F2-CAN-002, REQ-F2-KV-002)
The device's records must show no Step that includes the request's tag and starts later than 1000 ms
after the close (REQ-F2-CAN-002). A recomputation is a Step of the request, also a chunk of it that
samples nothing (`STEP_FLAG_NO_SAMPLE`), so a preempted request whose client has closed the
connection must not be recomputed. The KV blocks that the request held are checked by the flushes of
REQ-F2-KV-003 and REQ-F2-CAN-002; those that it shared with other requests, or that others wait for, stay with
them (REQ-F2-CAN-001). The grader reads the Steps of every request tag from the device's
records. The two bounds of 1000 ms differ: REQ-F2-CAN-002 bounds the start of
a Step, REQ-F2-CAN-001 the production of a token, and a token is produced when its Step ends.
A Step that includes the request after the close must therefore end, not only start, within 1000 ms
of the close. A Step that the device started before the server noticed the close runs to its end; a
prefill of 8192 tokens takes 624.0 ms. A request that waits or is preempted has nothing to
write, so the server learns of the close only by watching the connection also while it sends nothing;
a FIN counts as a close as well as an RST (`interfaces/openai-subset.md` Section 13).

**FAQ-24 — Does a recomputation change usage or the stream?** (REQ-F2-PRE-001)
No. completion_tokens counts the tokens of the generation once, however often their KV was
recomputed (REQ-F2-USG-001), and the device's count of tokens produced under the request's tag must
still equal completion_tokens (REQ-F2-USG-002): a recomputation samples no token whose value is
already known. It begins with one or more PREFILL entries that carry `STEP_FLAG_NO_SAMPLE`. They either
write all positions up to the one before the last known token, after which the last known token is
decoded as usual, or stop earlier, and a last PREFILL entry includes the last known token and samples at
that token's position, which gives the next new token (`interfaces/simaccel.md` Section 3.3). A single
entry that writes everything and samples at once is not used for a recomputation in this task
(`interfaces/openai-subset.md` Section 19). The recomputed KV
equals the dropped KV, and the next token equals the oracle's, when the recomputation sends the device
the token ids of the prompt and of the tokens that the device sampled for the request (not a new
encoding of their text), the request's sampling parameters, and the seed sent at the first prefill
(for a request without a seed, the seed that the server chose for it, FAQ-09). The rule of
`interfaces/simaccel.md` Section 3.3 holds for recomputed positions too: the i-th generated token is
sampled at pos_last = m + i − 2 for a prompt of m tokens, so a recomputation that includes the last
known token, the k-th, samples the (k + 1)-th at position m + k − 1. A stream does not repeat or skip a token event because of a preemption, and the held-back text
and the progress of the stop strings carry over the preemption (REQ-F2-SSE-001, REQ-F2-SSE-003).

**FAQ-25 — What does "every admitted request completes" mean in REQ-F2-PRE-002?** (REQ-F2-PRE-002, REQ-F2-PRE-001)
The order in which waiting requests are admitted, and which request is preempted, are yours within the
bounds of REQ-F2-PRE-003 (FAQ-39). REQ-F2-PRE-002 bounds the outcome only: during workload WL-F2-OVER,
every chat completion request that the server does not answer with HTTP status 503 succeeds within
600000 ms, and the requests sent during the overload phase that succeed amount to at least 5.5 per second
of the phase. The overload phase offers 21.5 requests per second for 12 s, more than the cluster completes, and
a recovery phase of 12 s at 5.5 requests per second follows, in which requests must succeed again; every request
of a phase has ended 120 s after the last request of the phase was scheduled to be sent. The in-flight limit of
REQ-F2-ERR-001 applies as always (HTTP status 503 with a Retry-After header at the limit, none below it).

**FAQ-26 — How is memory use measured?** (REQ-F2-RES-001)
The grader adds
up, for each node, the resident set size of every server process on it (`spec.md` Section 3: every process started
through the node agent and every process that such a process starts) every 1000 ms during every test
(`interfaces/observability.md` Section 6); the sum of each node must stay at or below 3221225472 bytes (3 GiB).
The device daemon is not a server process, so the memory of the device never counts in this sum. A
page shared by more than one server process counts once for each of them. What a preempted or waiting
request keeps in your server's memory (its prompt, its tokens, its decoder state) counts, so the
memory that queued and preempted requests need has to fit in the budget together with everything else,
also with 64 requests in flight. The sum is taken per node: the processes of a
node hold, within its budget, the requests in flight at the addresses of the `llm` service on that node, up to
64 at each address, and the requests that its replica serves.

**FAQ-27 — How does the grader count preemptions?** (REQ-F2-OBS-004)
From the device's records, by the rule of `interfaces/observability.md` Section 2: a Step entry under
a request tag that writes a position that an earlier Step entry under the same tag wrote on the same device in
the same epoch is a preemption record (a recomputation). A request is preempted when at least one preemption
record of its tag falls in the interval. The increase of
`llm_preemptions_total` must lie between the number of preempted
requests and the number of preemption records, so a server that counts each preemption once meets the
requirement however it recomputes (a recomputation in chunks gives one record per chunk), provided it
counts a preemption only once a record of it exists: when the first Step that recomputes the dropped
KV has completed (`interfaces/observability.md` Section 1). A preemption after which no such Step
completes, because the client closed the connection while the request was preempted, has no record
and must not be counted.

**FAQ-28 — How long does the grader wait for a response, and which loads do the tests use?** (REQ-F2-PRE-001, REQ-F2-ERR-003, REQ-F2-KV-002, REQ-F2-PRE-002)
Every bound runs from the moment the grader has completely sent the request (`spec.md` Sections 3
and 5): 600000 ms for a request of WL-F2-OVER (REQ-F2-PRE-002) and for a request of WL-F2-PREEMPT or
WL-F2-LONGCTX, also inside WL-F2-SOAK (their `response_wait_ms`); 120000 ms for every other chat completion
request. A run of an open-loop workload also ends 120 s after its last request was scheduled to be sent (`spec.md`
Section 7). REQ-F2-PRE-003, REQ-F2-PFX-004, REQ-F2-ERR-002 and REQ-F2-RTR-002 to REQ-F2-RTR-006 state shorter
bounds for parts of some responses. A request that needs longer fails, and so fails REQ-F2-PRE-001,
REQ-F2-ERR-003 or REQ-F2-KV-002, whichever the test judges. The largest loads of the tests, besides WL-F2-OVER,
WL-F2-EARLYSTOP and WL-F2-SOAK (their files state the load) and the open-loop loads of Sections 6 and 7 of spec.md:

| Tests | Largest load |
|---|---|
| Functional and mixed-load tests | 24 clients of WL-F2-MIX |
| Preemption and accounting tests | 24 clients of WL-F2-PREEMPT |
| Memory tests | 12 clients of WL-F2-PREEMPT together with WL-F2-PREFIX at 1.0 requests per second |
| Long-context tests | 6 clients of WL-F2-LONGCTX together with 16 of WL-F2-MIX |
| Tests of REQ-F2-PRE-003 | 10 clients with more than 7168 prompt tokens beside 6 small ones, or 60 clients with prompt_tokens plus max_tokens of at most 1280 beside one request of 8192 tokens |
| Prefix-sharing tests | 24 streams at once with prompts of up to 6300 tokens |
| Tests of device faults and disconnects | up to 60 requests at once with prompts of up to 4864 tokens and max_tokens of up to 3072, which together need more KV than the devices hold |
| Tests of a lost replica and of planned restarts | 24 requests at once with max_tokens of up to 3072 |
| Test of a slowed device (REQ-F2-RTR-003) | WL-F2-CONV at 5 requests per second |
| Overload bursts | 72 requests to one address, streaming or not, sent at once or in waves, with prompt_tokens and max_tokens of at most 256 |

**FAQ-29 — How does my server learn the tenants and their keys?** (REQ-F2-SEC-001)
Through `config.tenants` in the inventory (`interfaces/deploy.md` Section 3,
`interfaces/inventory.schema.json`). It is the only place where the server learns them: there is no
tenant management API, and the tenants do not change while a deployment runs. `tenants.yaml` has the
tenants of the dev deployment in the same structure. A graded deployment has the same ids and statuses as `tenants.yaml`, with other API keys, so a key cannot be built into the code (Section 11,
Integrity); a different set of tenants means a new deployment. The 401 and 403 answers and the order of
checks are in `interfaces/tenancy.md` Section 2. A node that goes down keeps the files of its `$IDD_DATA_DIR`, and its
services are started again by a second `deploy.sh up` with the same inventory (`interfaces/deploy.md` Sections 1 and 8), so a
node process can learn the tenants from its command line, its environment or a file under `$IDD_DATA_DIR`.

FAQ-30 and FAQ-31 are reserved for a later release.

**FAQ-32 — Which prefixes can be shared, and must the router and the replicas agree?** (REQ-F2-PFX-001)
Sharing is by token content and position. The KV of a block depends on all tokens before it
(`interfaces/simaccel.md` Section 1.1), so two requests can share a block only if their prompts are equal from the first
token to the end of that block, the tokens that the chat template adds at the start included (`interfaces/tokenizer.md` Section 7). The
same 16 tokens after a different prefix, or at a different position, have different KV, and mapping one block
into both sequences makes a response differ from the oracle. Only the blocks of 16 tokens that lie completely within the common prefix are
shared (`interfaces/simaccel.md` Section 1.2, property 6); the tokens of the last, partial block are prefilled again. A router that
places requests by one hash of the prompt blocks and replicas that index their caches in another way still give correct responses: a mismatch
costs prefill work and nothing else, provided that each replica decides on a hit from the tokens it holds. A shared block must stay
allocated and unchanged while another request or the cache refers to it, whether a request that shares it ends, is cancelled, is
preempted or is evicted (REQ-F2-CAN-001). The devices of this task offer no call that copies blocks (`interfaces/simaccel.md`, interface
version 0.1), so a shared block is protected by the server's own reference counts (`interfaces/simaccel.md` Section 3.4).

**FAQ-33 — What does `GET /admin/v1/kv` report?** (REQ-F2-PFX-003, REQ-F2-KV-003)
`prefix_cache_blocks` counts the device KV blocks that the prefix caches of the replicas that are up hold for reuse by later requests,
summed over the replicas; a block that in-flight requests also map counts once. The devices of this task have no host memory for KV
(FAQ-22), so the prefix cache holds device blocks only. Every address of the `admin` service answers for the whole
cluster, and a replica whose node is down is not counted. The grader checks five things: the answer is valid under KvView and comes within
5000 ms; in a quiescent window the number is at most the sum of the kv_blocks_allocated that the devices report; while no request is in
flight it is not smaller than that sum either, because the server holds no other block then (REQ-F2-KV-003); from
5 s to 60 s after the last response of a run of WL-F2-PREFIX of at least 20 s has ended, while the grader
sends nothing else, it is at least 256; and after a flush that returned 200, with no request in flight and none sent since the
flush, it is 0. So the cache keeps at least 256 blocks for 60000 ms after the last response has ended, unless a
flush frees them; after that it may evict blocks by age.

**FAQ-34 — How are the metrics of a cluster counted and added up?** (REQ-F2-OBS-003, REQ-F2-OBS-005)
The grader scrapes every address of the `metrics` service and adds up the series with the same
name and the same label values (`interfaces/observability.md` Section 1), so a request, a token or a block must be counted by exactly one
process: a request that a router and a replica both count in `llm_requests_total` makes the sum too large, and so does one that two
replicas count because it moved from one to the other. An increase of a counter is judged only between two quiescent windows between
which no node went down, no server process was killed or paused and no planned restart took place, because a process that ends takes its
counters with it (`interfaces/observability.md` Section 2); a DEVICE_ERROR, a SLOW fault, an overload burst and cancelled requests may lie
between them.

`llm_prefix_cache_hit_tokens_total` counts the prompt tokens that the server took from the prefix cache instead of prefilling them. Every
other prompt token is written by an entry with `STEP_FLAG_PREFILL`, the last prompt token included (REQ-F2-OBS-005): an engine that feeds
the last prompt token as a decode entry, which gives the same output, breaks the equality of REQ-F2-OBS-005 by one token for every
request. The cache works in whole blocks, so each request adds a multiple of 16, and a request that is not preempted has
completion_tokens − 1 decode entries. The equality for the prefix hits is checked only for intervals in which every request succeeded, no
request was preempted and no replica fault was injected.

**FAQ-35 — What does the hit rate of WL-F2-PREFIX count, and what is the load?** (REQ-F2-PFX-002, REQ-F2-SLO-003)
The hit rate is defined in Section 7 of spec.md: 1 − P / M, where P is the prefill tokens that the devices account to the tags of the requests of the
window and to all tags that start with `sys:` or `spec:`, and M is the sum of the prompt_tokens of those requests. A recomputation after a
preemption, a retry on another replica and a prefill that a replica repeats count in P again. Prefill work under a `sys:` or `spec:` tag, for
example to warm the cache, counts in P as well, so it cannot hide computation. The window of 28 s starts after a warm-up of 3 s, so the
cache is almost empty when it begins; REQ-F2-PFX-002 requires a hit rate of 0.41 in one run. The load is
`workload/WL-F2-PREFIX.yaml`: requests whose block ids begin with the same sequence begin with the same tokens; the file also assigns the tenants.

At 1.0 requests per second a run holds about 31 requests with prompts of 1032 to 1731 tokens (1386 on average). Every prompt begins with one of
a few shared prefixes of 1026 tokens, 1024 of which lie in whole blocks, and the rest of it is its own. A request whose prefix is
cached on the replica that serves it is therefore prefilled for about a quarter of its prompt, and a prefix has to be computed once on every
replica that serves it. Placing each request where its prefix is cached raises the hit rate; placing all of them on one replica makes the
requests wait for each other. With no block cached, a prefill of a prompt of 1400 tokens takes 93.6 ms of device time
(`interfaces/simaccel.md` Section 4).

**FAQ-36 — Which address does the grader use, and what does a list of addresses mean?** (REQ-F2-RTR-001)
For every chat completion request the grader picks one address of the `llm` service at random, unless the test addresses one address or each
of them in turn. When a request at a random address could not be delivered (connection
refused, or closed or reset before the first byte of the response), it sends it once more to another address of the list, with the same
`X-IDD-Request-Id` header and the same body; with one address, or at an address that the test has chosen, it does not send a request
again. The grader does not remove an address from the list when it fails.
The two attempts are one request: the device work of both is accounted to the same request tag, and the response to the second attempt is
judged. The first attempt may have reached a replica before the reset, and a replica that keeps producing tokens for it does so under the same
tag. For a request with temperature greater than 0 and no seed the grader takes, at each position, the earliest production under the tag
(`interfaces/openai-subset.md` Section 14), so the response matches only if both attempts sample with the same seed or the first attempt
produced no token; a seed that the server derives from the request tag, or a server that ends the first attempt before it produces a token,
meets this. Every address of `llm` serves the API for the whole deployment and for every
tenant, and the in-flight limit counts per address. REQ-F2-RTR-001 measures the shares of the device time charged to the tags of the requests that are scheduled in a 24 s window, which
starts 2 s after the start of the run. Every address of `admin` answers for the whole cluster, except `/healthz`, which answers for the
process behind the address. Every address of `metrics` exposes the metrics of the process behind it, and the grader adds the series up. One address
for each service complies (`interfaces/deploy.md` Section 6).

**FAQ-37 — How can a replica be lost, and may a request fail because of it?** (REQ-F2-RTR-002, REQ-F2-RTR-003, REQ-F2-RTR-004, REQ-F2-RTR-005)
The faults and their bounds are in Section 5 of spec.md. A valid request at an address of the `llm` service on another node never fails
because of one: no 503, no 500 and no error event, whether it was in flight at that moment or is sent afterwards. A stream pauses for at most
5000 ms and goes on with the next token. A connection that ends on the lost node is lost with it, and those requests are not judged. The
grader takes down, pauses or restarts one of `n1`, `n2` and `n3`; the task does not say which. If every address of the `llm` service is on
that node, there is no address left that could serve, and the requirement is not met; addresses on `n4`, or on at least two of `n1` to
`n3`, avoid this.

When a node goes down, every process on it is killed, its node agent stops answering and the grader resets its device at that moment. The
address of the node stays reachable: a new connection to any port of it is refused, and a connection that was open to a process on it is
closed or reset when that process is killed. When the node comes back, its node agent
answers again but has no services, and the grader calls `deploy.sh up` again with the same inventory, while the services of the other nodes keep
running (`interfaces/deploy.md` Section 1). From the moment the agent answers the node is up again (`spec.md` Section 3); its replica still
has to load the model.

A kill with SIGKILL ends the main process of one service, or those of all services of one node at once: the processes whose `pid` the node
agent reports (`interfaces/deploy.md` Section 4). The node agent then kills what is left of the process group, so a child of a killed
wrapper ends too. The grader does not restart anything. A node agent restarts only a service
that was started with `restart: on-failure`, so a process that the server needs within 15000 ms of its kill at the addresses that it served
(REQ-F2-RTR-004) is started with that policy or has a peer that takes over its work. The device of a killed process keeps the model and
everything that the process left on it (`interfaces/simaccel.md` Section 7.2 has the start-up sequence).
What a paused process looks like is in FAQ-41.

A SLOW fault makes every Step of one device take 4 times as long. In the test of REQ-F2-RTR-003 the grader holds it for 18 s, and the judged
requests are those sent from 3 s after the injection until the fault ends. At 5 requests per second of WL-F2-CONV these are about 75
requests, of which the slowed device may serve at most 10%, so a router has to notice the slow device within a few of its Steps.
`StepResponse.t_step_ns` of every Step is the device time charged for it, which a SLOW fault multiplies (`interfaces/simaccel.md`
Section 4), and the latency constants of the device are known. A probe, a Step under a `sys:` tag sent only to measure a device, runs no
differently from a client Step: after a flush
that finds no chat completion request in flight it must not run until the server next receives a chat completion request (REQ-F2-KV-003), a
probe that is open when the grader reads GetStats while nothing is in flight makes REQ-F2-KV-003 or REQ-F2-CAN-002 fail, and its prefill
counts in the hit rate of REQ-F2-PFX-002 as prefill under a `sys:` tag. After the fault, as after every other one, the replica has to take
its share of the work again (REQ-F2-RTR-001).

**FAQ-38 — Why is REQ-F2-CHK-001 about the token gap?** (REQ-F2-CHK-001)
TPOT is an average over the whole generation. A Step that prefills 7680 prompt tokens of one sequence takes
577.2 ms of device time, during which no stream on that device gets a token; for a response of 129 tokens this adds
4.5 ms to its TPOT (the time from the first to the last token event divided by 128), less than the 5 ms that the TPOT
budget adds to 5 × base_TPOT, while the client sees one pause of the whole length. Prompts shorter than the long class
also matter: a Step that prefills 4096 prompt tokens of one sequence takes 280.7 ms, and the short requests of
WL-F2-LONGMIX have prompts of up to 1024 tokens (70.0 ms each), so the prefill tokens of every Step count, not only
those of long prompts. The grader compares the p99 of the token gaps of all short requests in the window with that of
the reference (`spec.md` Section 7). The separate pacing rule requires 99% of token events in each applicable sample to arrive
within 250 ms of device production (REQ-F2-SLO-001). A token gap measures the pause itself, from the arrival at the grader of
one token event to the arrival of the next, so a server that writes two or more token events together makes the gap
longer. How an engine avoids the pause (chunked prefill, or any other way that keeps a
long prefill from occupying a whole Step) is yours to choose (Section 11, Design freedom). Long requests are not judged.

**FAQ-39 — In which order may I serve requests that wait for device memory?** (REQ-F2-PRE-003, REQ-F2-PRE-001)
In any order that keeps two promises, both counted by what the client sees. With at most 10 large requests
and at most 6 small ones in flight, as REQ-F2-PRE-003 defines them, the first token event of a small stream
arrives within 2000 ms, whether the large requests run, wait or are preempted at that moment. The large ones have more
than 7168 prompt tokens each, so no device holds three of them. And a request with max_tokens of at most 128 is
complete within 30000 ms after the last request sent before it has ended, however large its prompt is and whatever is
sent after it; a request that was admitted, preempted and not resumed is not complete. The order counts for the
deployment as a whole, whichever address and whichever replica the requests use. Within the rules of `spec.md`
Section 6.7, which request runs, which waits and which is preempted at any other time is yours.

**FAQ-40 — What happens when many requests with the same prefix arrive at once?** (REQ-F2-PFX-004, REQ-F2-RTR-001)
Two things are measured. REQ-F2-PFX-004 bounds the prefill tokens of all requests with a common prefix of S tokens
together: 4 × S, plus what each prompt has after the prefix, plus one block each. With 24 requests sent in the
same moment and nothing cached, that leaves room for one computation of the prefix per replica and one more. The
bound holds as well when the client of any of these requests closes its connection at any time, and every stream
whose client stays has its first token event within 5000 ms. REQ-F2-RTR-001 asks that a prefix that many requests
share is served by all three replicas while there is work for them: with 18 clients at once, each device takes at least
15% of the device time from the third second on. The rest of the requests of a deployment is not concerned: with
WL-F2-PREFIX at 1.0 requests per second, sending requests to the replica that has their prefix is what the hit rate of
REQ-F2-PFX-002 rewards (FAQ-35).

**FAQ-41 — What does a paused process look like from outside?** (REQ-F2-RTR-005)
Like one that has stopped answering. SIGSTOP suspends every process of every service of the node at once, for 10 to 20 s.
The kernel of the node goes on: it acknowledges data, keeps connections open and accepts new ones to the listening
ports until their backlog is full. No connection is closed or reset, and the node agent reports the services as
running. The device keeps running too; it finishes the Step it works on and then waits for the next call. Everything
that the stopped processes had received or were about to send is still there when they run again: they go on in the
middle of what they were doing, with timers that have expired in the meantime. The requests that they were serving have
gone on at other replicas by then, so from 1000 ms after they run again their device must not start a Step for one of
those (REQ-F2-RTR-005). The faults of a deployment do not overlap, so the other two nodes are up meanwhile.

**FAQ-42 — What is expected of a planned restart?** (REQ-F2-RTR-006)
The operators restart the services of one node after the other, for example to change a kernel, while the cluster is
in use. Every process of the node ends with exit code 0 within 20000 ms of the SIGTERM, whatever is running: a
generation of 4096 tokens takes far longer, so the end of the running requests is no plan for it. No request at an
address on another node notices: none fails, none is answered with 503, and no stream pauses for more than 5000 ms
between two token events. This holds until `deploy.sh up` has started the services again and every address of the `admin`
service answers `/readyz` with 200. The grader may then restart another node, so the requests in flight may move more
than once. Connections that end on the node that restarts are lost with it; the grader does not judge the requests on
them.
