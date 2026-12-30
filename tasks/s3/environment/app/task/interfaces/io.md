<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# I/O ABI and BlobStore

The existing Python→C++ local transport sends one byte `F` in a Unix-stream
sendmsg carrying exactly one SCM_RIGHTS descriptor. It then sends a 20-byte
little-endian header and the relative UTF-8 key. Header fields are magic S3IO
(4 bytes), version u16=1, operation u16=1 (PUT), key length u32, payload length
u64. The descriptor's file size equals payload length. The agent maps bounded
windows of the descriptor and forwards header,key,payload on the I/O TCP socket.
The server responds with u32 status, zero only after file and containing-directory
fsync and a successful complete BlobStore PUT. Nonzero indicates failure. EOF,
truncation and timeout are failures. Key length is 1..4096; absolute paths, empty
components, dot, dot-dot and NUL are invalid. Payload length is 0..8 GiB.

The caller retains ownership until acknowledgement; the agent closes its received
descriptor after the transfer. A changed design may introduce explicit queue
ownership and a versioned replacement ABI, but the written ABI and both sides
must agree. No descriptor is reused or unmapped while a consumer still reads it.
Bytes, offsets and lengths are unsigned little endian across the language boundary.

Evaluator BlobStore v2 accepts HTTP `PUT /objects/<key>`, `GET /objects/<key>`,
`HEAD /objects/<key>`, `DELETE /objects/<key>` and `GET /objects?prefix=<prefix>`.
Bearer token scope is this job prefix. PUT Content-Length is required. A 2xx PUT
means atomic durable replacement of one object; GET/HEAD returns Content-Length,
ETag with the lowercase hexadecimal SHA-256 in double quotes, and X-Object-Version.
LIST returns {objects:[{key,bytes,sha256,version}]}. HEAD, ETag and LIST describe
the bytes as they were uploaded. They do not show whether the stored bytes are
still intact; only the body of a GET does. The evaluator recomputes bytes
independently. DELETE returns 204 and is idempotent. 404 means
absent. 500/503, disconnected transfers and short bodies are retriable errors.
No multi-object atomicity is provided. Local and remote copies each consume the
checkpoint quota. Rates are 400,000,000 B/s aggregate and 100,000,000 B/s per
connection; a separate driver-owned observer records actual bytes and versions.

## Write authority and acknowledgement loss

Use the same bearer token for `POST /epochs/<job>` with a Content-Length and
a JSON body such as `{"attempt_id":"job-17-a0"}` (up to 4096 bytes). Use the
actual cohort's attempt ID. Both IDs match `[a-z0-9-]{1,96}`. A 200 response
contains `{"epoch":1}` for the first attempt. Each new attempt advances the
job's positive integer epoch by one. Requesting the active ID again returns
its existing epoch. A retired ID returns 409 and cannot regain authority.
An out-of-scope job returns 403. An invalid request body returns 400.

Acquire the epoch before starting that attempt's ranks or changing storage
on its behalf, including cleanup. Keep the original epoch on all outstanding
work. A restarted I/O service may reuse its persisted current epoch or repeat
the active request. Never assign a new cohort's authority to an old request.
To end the authority of a job's last cohort, request an epoch with an attempt ID
that no cohort uses, as described under "End of a job" in `checkpoint.md`. The
reply to an epoch request can take two seconds.

Every object PUT and DELETE, including retention and final-model writes,
requires exactly one `X-Write-Epoch` header with the active epoch in decimal
without leading zeros. Missing, malformed or stale epochs return 409 and
cannot create, replace or remove an object. The store checks PUT at admission
and again under the same lock as the atomic replacement. DELETE and epoch
advancement serialize with that replacement. A new epoch does not wait for a
pending upload to finish. List, GET and HEAD use the bearer token alone.
409 means the write must stop. A lost reply does not establish whether
installation took place. The server can finish work after the HTTP client
exits. A fully received upload consumes quota until it is installed or closed.

The I/O service of the starter implements PUT only. Publication, recovery,
cleanup, deletion and reservation are part of the change.
