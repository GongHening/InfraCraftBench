<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# SimAccel result recovery

On devices with this optional service, append `.replay` to the public device socket path. The service
runs beside the device and survives client exits. It retains sampled tokens from its own calls in memory
until release. Sequence closure, client disconnects and device Reset leave those records intact. Records
are local to one service instance. Device replacement and service or host loss are outside this guarantee.

Use the ordinary SimAccel 0.3 interface for model and adapter loading, block allocation, sequence closure
and block reclamation. For each recoverable sequence, use the service for OpenSeq and every Step. The
device applies its usual validation, timing, accounting and fault semantics. Direct Step calls bypass
the service and cannot be recovered here.

## Transport and identity

Use a fresh Unix stream connection per command. Send one UTF-8 JSON object followed by LF and read one
such reply. Each line may contain at most 131072 bytes including LF. Send the whole request within two
seconds of acceptance. All integers are JSON integers. Preserve the full unsigned 64-bit range where
applicable. The service admits commands in connection order. It can handle 16 simultaneous calls.
When saturated it can close a connection without replying.

Every request contains `op` and `key`. The key is a secret capability of 64 lowercase hexadecimal
characters. Use a new unpredictable key for each execution attempt, including a new attempt after an
incomplete sequence. Bind it durably to the region, authenticated tenant, logical request key, request
ID, exact input fingerprint and resolved model and adapter versions before sending `open`. For example,
hash an unambiguous encoding of these fields and a fresh 256-bit random nonce with SHA-256. Keep the
nonce, the capability and recovery metadata in the application's own protected journal. Never expose
the key to end users or reuse it after release. The service treats possession of the key as authority
over one record. No command lists attempts or looks up results by tag or sequence handle.

## Commands

Send exactly the fields specified, including `op` and `key`. The replies below describe successful
commands. Every success includes `"status":"ok"`.

### open

Also send `tag`, `model`, `lora`, `temperature`, `top_p` and `seed` for a single SimAccel sequence.
Use the request tag and the two uint32 handles from SimAccel, with `lora` zero for no adapter. The
temperature is in [0, 2], top-p in (0, 1], and seed is uint64. Convert signed seeds modulo 2^64.
The reply contains the sequence identity, consisting of `seq` and `epoch` (uint64), `tag`, `model`,
`lora`, `release` and `adapter`. The last two are native release names such as `sim-1b-v1`, with an
empty string for no adapter. Compare these fields to the intended execution and save the identity
before the first Step. A second open on an existing key fails with `conflict`.

### step

Also send `seq`, `epoch`, `flags`, `pos`, `keep`, `in_tokens` and `append_blocks`. These correspond to
one entry of StepRequest. The last two fields are arrays of uint32. Their lengths supply `n_in` and
`n_append`. Use contiguous input positions starting at zero. After each successful Step advance
`pos` by the length of `in_tokens`. Only one Step per attempt can be outstanding.

The reply contains `token` (uint32), `step_id`, `t_step_ns` and `epoch` (uint64) from the device.
A successful NO_SAMPLE entry returns zero and stores no sample. A sampled entry stores its token
and last input position before the reply is sent. Each attempt can retain at most 512 samples.
After an interrupted Step use `seal` to determine the result. Resending the Step could race the
original call.

### seal

Send only `op` and `key`. This permanently prevents new Steps for the attempt. An accepted operation
continues even if its caller disconnects. The service waits up to 250 ms for it to finish, then
returns `busy` if still pending. Retry `seal` in that case. Success returns the original sequence
identity and `samples`, an array of objects with `pos_last` (the final input position of the Step)
and `token`, both uint32, in production order. Repeated seals give the same result until release.

Verify the identity and positions against the journal. Decode the samples with the original stop
rules, EOS and maximum token count. A sealed prefix may still be incomplete. Record a completed
response and its charge together before release. An incomplete prefix can be discarded without
charging once its incompleteness is established.

### release

Send only `op` and `key`. Erase the sealed result after committing the response or discarding a
confirmed incomplete prefix. Success returns only the status. Releasing an absent key also succeeds.
Keep enough journal state to repeat the release if the reply is lost. The service has 128 attempt
slots and does not evict unacknowledged results. Closing the sequence and freeing its blocks remain
the caller's responsibility, separate from releasing the result.

## Errors and timeouts

A failure carries only a `status` string.

| Status | Meaning |
| --- | --- |
| `invalid` | Malformed command or a field outside the accepted format. |
| `missing` | No record for this key. After a successful open, an unexpected miss requires investigation. |
| `conflict` | Duplicate open, wrong sequence, epoch or position, Step after seal, or release before seal. |
| `busy` | Another operation on this key has yet to finish. Retry seal to settle the attempt. |
| `full` | No attempt slot or sample space remains. No device operation started for this command. |
| `device_error` | Open failed without allowing a Step, or the device definitively rejected or aborted the Step. A seal still returns any earlier samples. |
| `unknown` | The service cannot establish a native Step outcome. The record stays blocked, including for release. |

A timeout or disconnect between the application and this service leaves the result undetermined.
Keep the journal entry and seal the attempt. Do not infer that the device produced no output.
The service uses a 1 s native connect timeout, 2 s for ordinary native calls and a 600 s native Step
deadline so a client timeout or a temporary device hang can expire independently. An unresolved
native outcome (`unknown`) requires operator intervention. Never recompute or discard that attempt
on this basis.
