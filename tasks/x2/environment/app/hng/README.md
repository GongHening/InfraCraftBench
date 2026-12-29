<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# hng: hashed n-gram embedder (immutable)

The embedding library of the Quarry task, specified in `task/interfaces/embedding.md`.

| Path | Content |
| --- | --- |
| `c/hng.h`, `c/hng.c` | C11 library; `make -C hng/c` builds `build/libhng.so` and `build/libhng.a` |
| `c/hng_golden.c` | golden-vector checker; `make -C hng/c check` |
| `python/hng.py` | pure Python reference and ctypes binding (`hng.load_library(path)`) |
| `vectors/golden-v1.tsv`, `vectors/golden-v2.tsv` | golden vectors produced by the Python reference |

All files here are listed in `task/immutable.json` and must stay byte-identical. Link the C
library from any language (cgo, Rust FFI, Node addons are your choice), or reimplement it only if
the result is bit-identical on every input; the evaluator recomputes every score with this code.
The Python reference embeds about 150 chunks per second; use the C library for bulk work.
