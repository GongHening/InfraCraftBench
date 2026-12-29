<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance

Halyard, its incident narrative, its code, its workload generator and its interface cards
(other than the SimAccel and simtok files) are original synthetic material written for InfraCraftBench.
Halyard is not modeled on, affiliated with or endorsed by any company, product or open-source
project, and no organization's incident, telemetry, code or traffic is reproduced.

Public, general engineering facts informed the scenario: prefix (KV) caches keyed by token blocks,
cache-aware routing, chat templates that change between model versions, session-sticky canary
releases, Snowflake-style 64-bit ids and the loss of integer precision above 2^53 in JavaScript.
These are widely documented practices; no specific source text is copied.

The SimAccel device, its oracle and the simtok tokenizer belong to InfraCraftBench's F2 family; the
files in `task/interfaces/` with those names are exact copies of the F2 interface 0.3. The model
releases, adapter releases, templates `hy-chat/1` and `hy-chat/2`, default stop strings and cache
key schema `hyk/2` are task-local definitions layered on that device; SimAccel itself knows nothing
about templates, and it computes the same tokens for a release regardless of how a prompt was
rendered.

Realism limits: the code base is compact (about six thousand lines) and has no real commit history;
the defects were planted by the author. The simulated device produces pseudo-random text, so stop
strings were chosen for frequency rather than meaning. The workload is synthetic and its rates are
initial authoring values. Model weights are evaluator-provided opaque files. No component was built
or run during authoring.
