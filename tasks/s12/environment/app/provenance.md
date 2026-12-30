<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and realism limits

Juniper, its incident framing, code, workload and catalog are original synthetic material written
for InfraCraftBench task S12. No organization's system, incident, traffic or code is reproduced, and the
task has no affiliation with any vendor or project.

Borrowed public facts are general engineering knowledge: multi-adapter LoRA serving keeps many
adapters in host or disk storage and a few in accelerator slots, batches requests of different
adapters together, and must schedule adapter loads against decoding work (as discussed publicly for
systems such as S-LoRA and Punica). No code, scheduler or data from those projects is used, and
using such code is not part of the expected solution.

The device, tokenizer and their C ABI are the InfraCraftBench SimAccel interface 0.3 (`task/interfaces/`
copied unchanged from the F2 task family); its latency constants and adapter costs are the F2
modelled values, not measurements of real accelerators. The adapter catalog, Zipf popularity,
arrival rates and fault times are authored values; there is no production trace behind them.

The compact system uses a single base model and opaque, scaled adapter
weights. Thresholds have no independent calibration.
