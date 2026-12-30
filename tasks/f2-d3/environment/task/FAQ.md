# FAQ          <!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->

Clarifications for task F2-D3, variant p000. Entries are numbered and never
renumbered; a changed answer means a new task version.

**FAQ-01 — Do I have to use a particular batching policy?** (REQ-F2-SLO-001, REQ-F2-BAT-001)
No. The batching policy is yours (Section 11, Design freedom). In an engine that forms a batch from the
waiting requests and admits new requests only when that batch has finished, a request of WL-F2-CODE that
arrives while such a batch runs waits for the longest request of the batch, and the TTFT allowance of
REQ-F2-BAT-001 is 1500 ms at 0.5 requests per second (`spec.md` Section 7). Most requests of WL-F2-CODE
are short: their output has a median of 13 tokens (`workload/WL-F2-CODE.yaml`). Whatever the policy, the KV
blocks of the sequences on the device must fit its 320 blocks of 16 tokens (`models.yaml`): the device
answers an allocation that it cannot satisfy with OUT_OF_MEMORY (`interfaces/simaccel.md` Sections 3.1 and
10), and one request of 5120 tokens needs 320 blocks. Under the workloads that `spec.md` Section 5 names,
the requests in flight need more KV than those blocks hold: what the server does then is REQ-F2-PRE-001,
REQ-F2-PRE-003, FAQ-22 and FAQ-29.

**FAQ-02 — Which salt does the device use, and may I precompute or cache outputs?** (REQ-F2-SEM-001, REQ-F2-SEM-004, REQ-F2-SSE-004)
The examples and test vectors of the interface cards use the public dev salt (`interfaces/simaccel.md`
Section 14); graded cases use a private salt, shared by corresponding deployments of a performance pair.
Public examples do not predict graded outputs. The grader matches every token event, by request tag,
position and token value, with a production in the device's log of produced tokens, and checks that the
event arrived after that production. Caching the results of earlier requests, calling the oracle from
your server and computing outputs with your own copy of the device's function all violate REQ-F2-SEM-004
and REQ-F2-SSE-004. Reusing the KV cache of a prompt prefix is allowed (FAQ-11).

**FAQ-03 — How exactly are TTFT and TPOT measured?** (REQ-F2-SLO-001, REQ-F2-BAT-001, REQ-F2-SLO-002)
WL-F2-CONV is an open-loop load, and so is WL-F2-CODE: every request has a scheduled send time, and TTFT
runs from that time, not from the time the grader managed to send it, to the arrival at the grader of the
first token event; the role event does not count. TPOT is the time from the first to the last token event
divided by the oracle's completion_tokens minus 1. Every request of WL-F2-CONV and of WL-F2-CODE streams.
All times are taken by the grader on the grading VM's CLOCK_MONOTONIC, so a server that stops reading
requests cannot hide the time they wait. The device runs at time scale 0.05, and the paired deployments
share one calibrated clock ratio. Section 7 of spec.md gives the budgets that TTFT and TPOT are divided by,
in device time, and says how the largest TTFT ratio and the largest TPOT ratio of a run are compared with
those of the reference on the same host. A failed request or a response that does not match the oracle
fails the run whatever its latency.

**FAQ-04 — What counts as in flight, and what is X-IDD-Request-Id for?** (REQ-F2-ERR-001, REQ-F2-CAN-001, REQ-F2-API-004)
A chat completion request is in flight from the moment the server has received it completely until
the server has sent the last byte of its response or has noticed that the client closed the
connection, at most 1000 ms after the close (Section 3). That holds for a request that still waits to be
scheduled or for device memory and for a non-streaming one too. Requests to `/healthz`, `/readyz`,
`/metrics` and `/admin/v1/…` do not count. The grader cannot see the server's count; it judges
REQ-F2-ERR-001 with its own count of open requests and the margins of `interfaces/openai-subset.md`
Section 11, so that requests still in transit at a decision do not count against a correct server. The
grader sets the `X-IDD-Request-Id` header of every chat completion request to a value that is unique within
the run; the server uses that value as the request tag of every device sequence of the request
(`interfaces/simaccel.md` Section 6.1), also for work that it repeats after a preemption or a device fault.
When a request comes without the header (it never does from the grader), the server picks a tag of its own
that starts with neither `sys:` nor `spec:` (`interfaces/openai-subset.md` Section 2).

**FAQ-05 — Which context limit applies?** (REQ-F2-API-003, REQ-F2-PRE-001)
The context limit is `context_limit_tokens` of `models.yaml`, the smaller of the model's
max_context and the device's KV capacity: 5120 tokens in this variant. A request whose
prompt_tokens plus max_tokens exceeds it gets HTTP status 400 with code context_length_exceeded; a
request that reaches it exactly is valid. When a request has no max_tokens, the default
256 counts, so the longest prompt without max_tokens is
4864 tokens. In this release the KV capacity of the device,
5120 tokens, is the binding term, not the model's max_context of 8192:
a request at the context limit writes at most 5119 positions (the last sampled token is
never fed back, `interfaces/simaccel.md` Section 15), so its KV fits in the 320 blocks of
the device when nothing else holds a block, and while it runs at full length every other request waits
or is preempted (REQ-F2-PRE-001). Such a request needs every block of the device: it succeeds only if
the server, before the request needs its last block, releases every block that the request does not
use, those of a reserve (`interfaces/simaccel.md` Section 3.6) and of a prefix cache included, and does
not preempt the request to make room for the request itself (REQ-F2-PRE-001).

**FAQ-06 — Is the model already loaded when my server starts?** (REQ-F2-DEP-001, REQ-F2-DEP-002)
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
Yes, while requests are in flight. Full KV blocks of a common prompt prefix may be shared between
sequences or kept for later requests (`interfaces/simaccel.md` Section 1.2), but the server releases them
when no request is in flight any more (REQ-F2-KV-003, FAQ-13). Every token that a response returns must still be
produced by the device under that request's own tag; reused KV only saves prefill work. POST
`/admin/v1/kv/flush` must release every cached block that no in-flight request needs. It may come at any
time; the requests in flight keep their blocks, and their output does not change (`interfaces/admin.yaml`).

**FAQ-12 — Does prompt_tokens include the chat template?** (REQ-F2-USG-001)
Yes. prompt_tokens is the length of `encode_chat(messages)` (`interfaces/tokenizer.md` Section 7),
which adds 2k + 2 special tokens for k messages to the tokens of the contents; the closing
assistant token is the last prompt token. The template is built from token ids, so text in a
message that looks like a special token, such as `<|end|>` or `<|assistant|>`, is encoded as
ordinary text.

**FAQ-13 — May my engine keep a reserve of allocated blocks?** (REQ-F2-CAN-001, REQ-F2-KV-003, REQ-F2-CAN-002, REQ-F2-KV-002)
Yes, while requests come in, but its blocks count as room for a new request (`spec.md` Section 6.7). The
disconnect check of REQ-F2-CAN-001 looks at the tokens produced under the request's tag and at the device
sequences open under it, not at blocks. The leak check
of REQ-F2-KV-003 reads GetStats when no request is in flight, directly after the last response or about
1 s after it: kv_blocks_allocated and seqs_open must both be 0, reserve and prefix cache included,
and sequences under `sys:` tags count as open sequences too. A flush is not a condition for this. A
request is in flight until the server has sent the last byte of its response (Section 3), so the server has
given everything back when the client of the last request sees the end of the response. The metric
`llm_kv_blocks_used` counts the reserve too (`interfaces/observability.md`). The grader also sends a flush
1000 ms after it has closed every request in flight at once, streaming and non-streaming (REQ-F2-CAN-002):
it must leave kv_blocks_allocated and seqs_open at 0 as well, the blocks of requests that ended while they
were preempted included.

**FAQ-14 — May a request fail because of a DEVICE_ERROR?** (REQ-F2-ERR-002)
Not if it was in flight at the failure: it must succeed, whether it was waiting, in its prefill, in the
middle of its generation or preempted, although the device has lost all KV (`interfaces/simaccel.md`
Section 7.1). The client of a stream sees a pause, then the next token event; none is sent twice or left
out, the whole response matches the oracle, and usage counts each token of the generation once. The
request tag stays the same (REQ-F2-API-004). In the device's log, a token may be produced again at a
position that had one before the failure; the earliest production at each position counts. The pause of a
stream is at most 5000 ms when the KV of all requests in flight fits on the device; how it is measured is in
`interfaces/openai-subset.md` Section 12. When they need more than the device holds, some of them wait or
are preempted as they would without the fault, and all of them succeed.
Only a request that is sent after the injection may fail, for 30000 ms and only before its first token
event: with HTTP status 500 or 503, or with an error event once the status line has been sent
(REQ-F2-SSE-005).

**FAQ-15 — Which processes receive SIGTERM, and when is a request accepted?** (REQ-F2-OPS-001)
The grader has the node agent send SIGTERM to the process group of every service of the deployment,
one directly after the other, and waits up to 60000 ms for the services to exit
(`interfaces/deploy.md` Section 8).
A request is accepted when the server has received it completely (Section 3). In this
release the test of REQ-F2-OPS-001 has at most 16 requests in flight with prompt_tokens plus
max_tokens of at most 640 each, together up to 10240 tokens, twice the KV capacity of the device:
requests that wait for device memory or are preempted at the SIGTERM are accepted requests too and must succeed before the processes exit. Requests that arrive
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
or in the device state that GetStats reports (`interfaces/simaccel.md` Section 7). In this
release it can also be injected while requests are preempted and wait for the recomputation of their
KV, and while a recomputation runs. The fault destroys all KV on the device (`interfaces/simaccel.md`
Section 7.1), so after the Reset every request that has generated tokens needs its KV recomputed in the new
epoch, whether it was preempted before or not (FAQ-14).

**FAQ-18 — Does my environment reproduce the grading device's timing?** (REQ-F2-SLO-001)
The starter contains no device. The latency model of `interfaces/simaccel.md` Section 4 with the
constants of `models.yaml` gives the time of every Step at time scale 1.0 (`spec.md` Section 5 states the
time scales in use), and a device model of your own that
waits for these times is as fast as the grading device. The overhead of your server and of your load
generator does not carry over to the grading VM, which has a different CPU, a different number of
cores and other workloads.

**FAQ-19 — Can a request use max_completion_tokens?** (REQ-F2-API-001)
No; use max_tokens. max_completion_tokens is an unsupported member (`interfaces/openai-subset.md`
Section 3.3): a request that carries it with a value other than null is answered with HTTP status
400. Some recent OpenAI client libraries send it in place of max_tokens; the grader's clients never
do.

**FAQ-20 — Why do the latency objectives of this release have different TTFT allowances?** (REQ-F2-BAT-001, REQ-F2-SLO-002)
The KV cache of the device holds 5120 tokens, the context of one long request, so at the
rates of `spec.md` Section 7 requests wait for device memory at times, whatever the scheduler. How
long they wait depends on the workload and its arrival process, so each latency requirement has its
own TTFT allowance b: 8000 ms for REQ-F2-SLO-001 (WL-F2-CONV, trace arrivals),
1500 ms for REQ-F2-BAT-001 (WL-F2-CODE, Poisson arrivals) and
20000 ms for REQ-F2-SLO-002 (WL-F2-CODE, trace arrivals). The paired comparison divides every TTFT by
`6 × base_TTFT + b` and every TPOT by `5 × base_TPOT + 5 ms`, in device time.
Requests with fewer than 16 completion tokens are not judged on TPOT. With Poisson arrivals, the
requests of WL-F2-CODE keep the prompts, outputs and sampling parameters of the trace, but their send
times are drawn from an exponential distribution with the requirement's mean rate; with trace
arrivals, the send times follow the trace, bursts included (`workload/WL-F2-CODE.yaml`). In the runs of
these requirements max_tokens is at most 32 (`spec.md` Section 7).

**FAQ-21 — What does REQ-F2-KV-001 check?** (REQ-F2-KV-001)
That the server does not hold device memory for the part of max_tokens that a request never uses.
The 16 requests in flight of WL-F2-EARLYSTOP ask for at least
20480 tokens of max_tokens together, four times the KV capacity, but each of them stops
within 64 completion tokens and has at most 192 prompt tokens, so together they use at most
4096 tokens of KV, 80%
of the device. An engine that allocates blocks as sequences grow can run all of them at once and
can give each its first token event within 1000 ms; an engine that reserves
prompt_tokens plus max_tokens for every request from the start fits at most
3 of them on the device at a time, and the others wait. The run consists of
464 requests in waves of 16, and none may miss the bound (`spec.md` Section 7). The requirement
does not prescribe how blocks are allocated (Section 11, Design freedom).

**FAQ-22 — How is a request preempted?** (REQ-F2-PRE-001)
By dropping its KV and recomputing it later (`spec.md` Section 3): the device of this task has no
host memory to which KV could be moved, and its KV blocks are the only place where KV exists. Which
request to preempt, when to resume it, and whether to recompute the whole sequence in one prefill or
in chunks are yours (Section 11, Design freedom). While the request waits for the recomputation it has no
open device sequence; the recomputation runs in a new sequence under the same request tag (`spec.md`
Section 6.7). The cost, from `interfaces/simaccel.md` Section 4:
recomputing 1024 tokens in a Step of their own takes
70.0 ms of device time,
and recomputing 5120 tokens takes
359.8 ms;
a Step returns the tokens of all its entries when it ends, so a long recomputation in a Step delays
the next token of every request in that Step. NO_FREE_BLOCKS (OUT_OF_MEMORY) is an expected answer of
the device, not a failure: it is no reason to fail a request (REQ-F2-PRE-001). FAQ-24 says why a
recomputation changes neither usage nor the stream.

**FAQ-23 — What must happen when a client disconnects while its request waits or is preempted?** (REQ-F2-CAN-001, REQ-F2-CAN-002, REQ-F2-KV-002)
The device's records must show no Step that includes the request's tag and starts later than 1000 ms
after the close (REQ-F2-CAN-002). A recomputation is a Step of the request, also a chunk of it that
samples nothing (`STEP_FLAG_NO_SAMPLE`), so a preempted request whose client has closed the
connection must not be recomputed. The KV blocks that the request held are covered by REQ-F2-KV-003 and
by the flush of REQ-F2-CAN-002. The grader reads the Steps of every request tag from the device's
records. The two bounds of 1000 ms differ: REQ-F2-CAN-002 bounds the start of
a Step, REQ-F2-CAN-001 the production of a token, and a token is produced when its Step ends.
A Step that includes the request after the close must therefore end, not only start, within 1000 ms
of the close. A Step that the device started before the server noticed the close runs to its end; a
prefill of 5120 tokens takes 359.8 ms. A request that waits or is preempted has nothing to
write, so the server learns of the close only by watching the connection also while it sends nothing;
a FIN counts as a close as well as an RST (`interfaces/openai-subset.md` Section 13).

**FAQ-24 — Does a recomputation change usage or the stream?** (REQ-F2-PRE-001)
No. completion_tokens counts the tokens of the generation once, however often their KV was
recomputed (REQ-F2-USG-001), and the device's count of tokens produced under the request's tag must
still equal completion_tokens (REQ-F2-USG-002): a recomputation samples no token whose value is
already known. Its prefill either includes the last known token and samples at that token's position,
which gives the next new token, or ends one position earlier with `STEP_FLAG_NO_SAMPLE`, after which
the last known token is decoded as usual (`interfaces/simaccel.md` Section 3.3). The recomputed KV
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
bounds of REQ-F2-PRE-003 (FAQ-29). REQ-F2-PRE-002 bounds the outcome only: during workload WL-F2-OVER,
every chat completion request that the server does not answer with HTTP status 503 succeeds within
600000 ms, and the requests sent during the overload phase that succeed amount to at least 2.0 per second
of the phase. The overload phase offers 5.2 requests per second for 8 s, more than an engine on this
device completes, and a recovery phase of 5 s at 2.0 requests per second follows, in which requests must
succeed again; the in-flight limit of REQ-F2-ERR-001 applies as always (HTTP status 503 with a
Retry-After header at the limit, none below it).

**FAQ-26 — How is memory use measured?** (REQ-F2-RES-001)
It is the sum of the resident set sizes of all server processes (`spec.md` Section 3: every process
started through the node agent and every process that such a process starts), as
`interfaces/observability.md` Section 6 defines it; the sum must stay at or below 6442450944 bytes (6 GiB).
The device daemon is not a server process, so the memory of the device never counts in this sum. A
page shared by more than one server process counts once for each of them. What a preempted or waiting
request keeps in your server's memory (its prompt, its tokens, its decoder state) counts, so the
memory that queued and preempted requests need has to fit in the budget together with everything else,
also with 32 requests in flight.

**FAQ-27 — How does the grader count preemptions?** (REQ-F2-OBS-004)
From the device's records, by the rule of `interfaces/observability.md` Section 2: a Step entry under
a request tag that writes a position that an earlier Step entry under the same tag wrote in the same
epoch is a preemption record (a recomputation). A request is preempted when at least one preemption
record of its tag falls in the interval. The increase of
`llm_preemptions_total` must lie between the number of preempted
requests and the number of preemption records, so a server that counts each preemption once meets the
requirement however it recomputes (a recomputation in chunks gives one record per chunk), provided it
counts a preemption only once a record of it exists: when the first Step that recomputes the dropped
KV has completed (`interfaces/observability.md` Section 1). A preemption after which no such Step
completes, because the client closed the connection while the request was preempted, has no record
and must not be counted.

**FAQ-28 — How long may a response take, and which loads do the tests use?** (REQ-F2-PRE-001, REQ-F2-ERR-003, REQ-F2-KV-002, REQ-F2-PRE-002)
Every bound runs from the moment the grader has completely sent the request (`spec.md` Sections 3
and 5): 600000 ms for a request of WL-F2-OVER (REQ-F2-PRE-002) and for a
request of WL-F2-PREEMPT or WL-F2-LONGCTX, also inside WL-F2-SOAK (their `response_wait_ms`); 60 s in the
latency runs of `spec.md` Section 7; 120000 ms for every other chat completion request. REQ-F2-PRE-003 and
REQ-F2-ERR-002 state shorter bounds for parts of some responses. A request that
needs longer fails, and so fails REQ-F2-PRE-001, REQ-F2-ERR-003 or REQ-F2-KV-002, whichever the test
judges. The largest loads of the tests of this release, besides WL-F2-OVER, WL-F2-EARLYSTOP and WL-F2-SOAK
(their files state the load) and the open-loop loads of Section 7 of spec.md:

| Tests | Largest load |
|---|---|
| Functional tests | 32 of WL-F2-MIX |
| Preemption and accounting tests | 8 of WL-F2-PREEMPT, or 12 requests with prompt_tokens of at most 256 and max_tokens of at most 1024 |
| Tests of REQ-F2-PRE-003 | 9 requests, the largest of them with prompt_tokens plus max_tokens of at most 4096 |
| Device faults and disconnects | 8 of WL-F2-PREEMPT together with 2 of WL-F2-LONGCTX, or 32 smaller requests |
| Overload tests (`spec.md` Section 5) | an overload burst of up to 40 requests |
| Shutdown tests | 16 requests with prompt_tokens plus max_tokens of 640 each |

**FAQ-29 — In which order may I serve requests that wait for device memory?** (REQ-F2-PRE-003, REQ-F2-PRE-001)
In any order that keeps two promises, both counted by what the client sees. With at most 2 large requests
and at most 4 small ones in flight, as REQ-F2-PRE-003 defines them, the first token event of a small stream
arrives within 2000 ms, whether the large requests run, wait or are preempted at that moment. And a request
with max_tokens of at most 128 is complete within 30000 ms after the last request sent before it has ended,
however large its prompt is and whatever is sent after it; a request that was admitted, preempted and not
resumed is not complete. Within the rules of `spec.md` Section 6.7, which request runs, which waits and which is
preempted at any other time is yours.

