<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
Juniper v2 uses HTTP/1.1 on the topology's io_address. The Go controller activates
one attempt with POST /v2/JOB/switch and fences it with a null attempt. Each rank
declares exact file lengths at /v2/JOB/ATTEMPT/STEP/RANK/declare. Transfer begins
after all four declarations fit the job's decimal byte quota. The ready reply
includes the journaled file list so a retry can resume the same snapshot.
Repeated identical declarations reuse the existing reservation. PUT at the sibling
file name streams precisely Content-Length bytes. Rank, step and attempt travel in
the URL, independent of byte length. Python's detached tensors own their storage
through acknowledgment. The immutable padding memoryview remains pinned by the
writer until the PUT returns. Each transfer uses an independent connection.
Each rank can send its padding while it uploads the three smaller files in
order. It joins both transfers before requesting or waiting for publication.

After its transfers, rank zero authorizes publication via POST .../STEP/publish.
The I/O node waits for sixteen synced shard records before acting on that
authorization. Other ranks use GET .../STEP/progress to wait for the commit.
The declaration, publication and progress requests can wait up to two seconds
for their respective journal transitions. An incomplete reply triggers a new
request. Waiters release the journal lock while blocked and recheck the active
attempt on wake. A switch wakes them before draining the old writer leases.

The node streams each shard to local staging and versioned BlobStore in 1 MiB
chunks (64 KiB in the scaled profile). A shard becomes eligible for publication
after networking acknowledges the exact bytes and the local file and its
directory have been synced. The node
syncs the local manifest, checks cohort liveness, mirrors the manifest, renames
the staging directory and fsyncs its parent before cataloging the step.
POST .../ATTEMPT/final publishes the terminal rank-zero model. HTTP 409 fences a
stale attempt. Temporary transport/storage errors have non-2xx responses. The
worker's job policy controls retry of the same captured bytes or gang failure.

Before admitting a new attempt or removing its predecessor's files, the I/O
node posts {"attempt_id":"ATTEMPT"} to BlobStore v2 at /epochs/JOB. The
controller reuses the attempt ID on a switch retry. The node persists the
returned epoch with the active attempt so a restarted service can resume it.
Each writer takes its epoch at admission and sends X-Write-Epoch on every
PUT and DELETE, including retention cleanup and final model publication.
An old PUT can outlive the I/O process, but BlobStore rejects it with HTTP
409 if its epoch has expired by the time it would change the object.

With the old writer fenced, the node reconciles each outstanding transaction
before choosing a resume step. It reconstructs the expected manifest from
the original attempt's durable shard records and checks the manifest and
sixteen files against local sizes and SHA-256 digests and remote HEAD sizes
and ETags. An absent remote manifest leaves the generation incomplete. The
node removes its remnants and falls back to the newest valid checkpoint.
If both copies are complete, the node finishes any pending directory rename
and catalog update, preserving the original attempt and object versions.
