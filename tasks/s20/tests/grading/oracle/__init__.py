"""Evaluator-owned reference implementation of the S20 Wren v2 data contract.

Modules: wnf (WNF-1), tokenizer (wren-tok-v2), shards (wren-shard-v1 and the
manifest), dataplan (dedup, packing, plan identity), order (WDO-2 and loader
state), fuzz (seeded conformance inputs). Standard library only; never imports
participant code.
"""
