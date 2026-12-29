"""SimAccel oracle access (simaccel.md section 15) for answer verification.

The oracle package is evaluator-provisioned (facility --oracle-dir: a copy of the F2 SimAccel tree
with oracle/simaccel_oracle, simtok/python/simtok.py and simtok/vocab/simtok-v0.merges), pinned by
the runtime lock together with the core library (--simaccel-lib) and the tokenizer library
(--simtok-lib). The run salt (--salt-file) is private to the evaluator.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

from common import Incomplete, InfraError


class OracleBridge:
    def __init__(self, oracle_dir, simaccel_lib, simtok_lib, salt_file):
        if not all((oracle_dir, simaccel_lib, simtok_lib, salt_file)):
            raise Incomplete("SimAccel oracle facilities are not configured")
        oracle_dir = Path(oracle_dir)
        vocab = oracle_dir / "simtok" / "vocab" / "simtok-v0.merges"
        package = oracle_dir / "oracle"
        if not (package / "simaccel_oracle" / "oracle.py").is_file() or not vocab.is_file():
            raise InfraError("oracle_dir does not have the SimAccel oracle layout")
        os.environ["SIMACCEL_LIB"] = str(simaccel_lib)
        os.environ["SIMTOK_LIB"] = str(simtok_lib)
        os.environ["SIMACCEL_SIMTOK_DIR"] = str(oracle_dir / "simtok" / "python")
        os.environ["SIMACCEL_VOCAB"] = str(vocab)
        if str(package) not in sys.path:
            sys.path.insert(0, str(package))
        try:
            from simaccel_oracle import Oracle
        except Exception as exc:
            raise InfraError("cannot import the SimAccel oracle: %s" % exc) from None
        salt = Path(salt_file).read_bytes()
        if len(salt) != 16 or not any(salt):
            raise InfraError("run salt must be 16 bytes, not all zero")
        self._Oracle, self._salt = Oracle, bytearray(salt)
        self.vocab, self.lib = str(vocab), str(simaccel_lib)
        self._oracles = {}
        self._cache = {}

    def oracle(self, model):
        if model not in self._oracles:
            try:
                self._oracles[model] = self._Oracle(model, bytes(self._salt), lib_path=self.lib, vocab_path=self.vocab)
            except Exception as exc:
                raise InfraError("SimAccel oracle for %s unavailable: %s" % (model, exc)) from None
        return self._oracles[model]

    def count(self, model, messages):
        return len(self.oracle(model).encode_chat(messages))

    def run(self, model, messages, temperature, top_p, seed, max_tokens):
        key = repr((model, messages, temperature, top_p, seed, max_tokens))
        if key in self._cache:
            return self._cache[key]
        o = self.oracle(model)
        result = o.run(messages=messages, temperature=temperature, top_p=top_p, seed=seed, max_tokens=max_tokens, stop=())
        texts = []
        with o._v.tok.stream(()) as stream:
            for index, token in enumerate(result["tokens"]):
                if token == o.eos:
                    texts.append(stream.finish())
                else:
                    text = stream.push(token)
                    if index == len(result["tokens"]) - 1:
                        text += stream.finish()
                    texts.append(text)
        result = dict(result, event_texts=texts)
        if len(self._cache) > 20000:
            self._cache.clear()
        self._cache[key] = result
        return result

    def close(self):
        for oracle in self._oracles.values():
            try:
                oracle.close()
            except Exception:
                pass
        for i in range(len(self._salt)):
            self._salt[i] = 0
