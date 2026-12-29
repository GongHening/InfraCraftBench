<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limits

Fennel is an original, synthetic system written for this benchmark task. Its engine, gateway,
control plane, SDKs and deployment scripts were authored from scratch; no code of an existing
inference server, gateway, disaggregation framework or SDK was copied, adapted or translated.

The architectural idea of separating prefill and decode onto different accelerators, and the
trade-off between time to first token and time per output token that motivates it, are public
knowledge from published systems research (for example DistServe, OSDI 2024, and Splitwise, ISCA
2024). No text, code, measurement or configuration of those works or of any company's deployment is
reproduced, and the task has no affiliation with their authors.

The SimAccel device, its fabric and the simtok tokenizer are the benchmark's own simulators; the
files in `task/interfaces/` named `simaccel.*`, `simaccel_core.h`, `sac_pow.c`, `simtok.h` and
`tokenizer.md` are exact copies of the shared F2 interface cards.

Realism limits, stated plainly:

- The repository is about 7,000 lines, not the size or history of a production service; it has no
  multi-author evolution history. Its defects and the abandoned pilot were written for this task.
- The workloads are synthetic. Prompt payloads are generated to have predictable token counts; they
  are not real conversations and not a trace of any service.
- All latency and deadline thresholds are provisional development values, not measurements.
- Nothing was built, deployed or measured while the task was authored.
