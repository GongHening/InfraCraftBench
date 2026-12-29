<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Provenance and limitations

Wren, its incident, timeline, figures, component names and code are original
synthetic benchmark material written for InfraCraftBench. No real organization's
code, incident data, corpus or operational records are reproduced, and the task
implies no affiliation with any project mentioned below.

## Public facts the contract builds on

* Unicode normalization (Unicode Standard Annex #15) and the "U+FFFD substitution
  of maximal subparts" practice for ill-formed UTF-8 (Unicode Standard, section
  3.9). WNF-1 is a task-local restriction of canonical composition to a frozen
  table derived once from UCD 15.1.0 data; the table in `task/interfaces/wnf1.tsv`
  is authoritative for this task.
* Smooth weighted round robin, the deterministic interleaving popularized by the
  nginx upstream module.
* PCG64 (XSL-RR 128/64, O'Neill), Lemire's bounded integer method and the
  Fisher-Yates shuffle, as already used by the InfraCraftBench F3 training family.
* The problem class itself (resumable, deterministic data loading independent of
  node count, exactly-once delivery across restarts and elastic resizing) is
  publicly discussed by open-source projects such as MosaicML Streaming and
  PyTorch's stateful data loaders. Only the problem statement is borrowed; no
  design, code or text was copied.

## What is synthetic and what is not claimed

* The dataset is generated from word lists by `task/workload/gen_corpus.py`; it
  imitates the Unicode and duplication properties of mixed web, book, code and
  forum text but is not real text. `task/workload/incident.csv` is an authored
  illustration, not measurement data.
* The immutable trainer (tiny GPT over Gloo), checkpoint codec and audit client
  are adapted from the repository-original InfraCraftBench F3 workload.
* The legacy code base is compact (about five thousand lines across Rust, Go,
  Python and shell) and below a production system's size and history; it has no
  simulated commit history. Its defects are deliberate and spread across layers.
* Thresholds are provisional and uncalibrated. No build, deployment, training
  run, fault injection or reference implementation was executed while authoring
  this package; Rust and Go sources were reviewed but not compiled here.
