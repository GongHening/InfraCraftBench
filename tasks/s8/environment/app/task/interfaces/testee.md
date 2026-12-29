<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Testee driver card (lattice-testee-v1, LTP/1)

The evaluator drives the client libraries through two programs that you keep
working:

* `tools/testee-py --spec SPEC` uses the Python SDK (`lattice`) and nothing else;
* `bin/lattice-ctestee --spec SPEC` (built by `build.sh`) uses only the C ABI
  in `lattice.h`.

`SPEC` is the connection spec string of `lattice.h`. Each testee holds exactly one
connection. The evaluator starts every testee in its own process group and may
SIGSTOP, SIGCONT or SIGKILL it at any time; that is how client pauses and client
crashes are produced.

## Wire format

stdin carries requests and stdout carries responses, one line each, UTF-8,
terminated by `\n`. Fields are separated by a single space. Every field is
percent-encoded: bytes outside `[A-Za-z0-9._~/-]` are written as `%XX`
(upper-case hex). Requests are processed strictly in order; one response per
request. stderr may carry logs. A request:

```text
<id> <op> <arg>...
```

Responses are `<id> ok <field>...` or `<id> err <ERRNAME> <errno> [<class>]`.
`<class>` is reported by `testee-py` only: the name of the Python exception class
that the SDK raised. Integers are unsigned decimal unless stated otherwise.

Reject an embedded NUL (`%00`) in either clone path with `EINVAL` before
converting arguments to C strings. Never operate on a truncated path prefix.

| Request | Success fields | Notes |
| --- | --- | --- |
| `hello` | `<lang> <sdk-version>` | `lang` is `python` or `c` |
| `mkdir <path>` / `create <path>` | `<ino>` | |
| `unlink <path>` / `rmdir <path>` | | |
| `rename <src> <dst>` / `link <src> <dst>` | | |
| `stat <path>` / `fstat <fd>` | `<ino> <f\|d> <nlink> <size> <mtime_ns>` | `mtime_ns` signed |
| `readdir <path>` | `<n>` then `n` triples `<name> <ino> <f\|d>` | sorted by name bytes |
| `open <path> <mode>` | `<fd>` | mode `r`, `w` (create+truncate), `rw` (read/write existing), `x` (exclusive create, write) |
| `close <fd>` / `fsync <fd>` / `truncate <fd> <size>` | | |
| `hexwrite <fd> <offset> <hex>` | `<written>` | |
| `hexread <fd> <offset> <count>` | `<hex>` | short read at EOF; `-` when 0 bytes were read |
| `pwrite <fd> <offset> <count> <token>` | `<written>` | bytes from the content generator below |
| `pread <fd> <offset> <count>` | `<n> <sha256-hex> <head-hex>` | head = first `min(n,32)` bytes |
| `stage <parent> <name>` | `<stage-path>` | v2 |
| `clone <src> <dst>` | `<ino>` | v2, both drivers, see `publish.md` |
| `publish <stage-path> <manifest-json> <token>` | | v2 |
| `statfs` | `<capacity> <physical> <logical> <reclaimable> <files>` | v2 |
| `quit` | | then exit 0 |

`bin/lattice-ctestee` implements every request except `pwrite` and `pread`,
for which it answers `err ENOSYS 38`. Both testees answer `ENOSYS` for unknown
requests. A testee never retries by itself and never invents results.

## Content generator (synthetic, deterministic)

`pwrite <fd> <offset> <count> <token>` writes the bytes `[offset, offset+count)` of
the infinite synthetic stream `S(token)`, where `token` is an unsigned 64-bit
decimal:

1. Block `b` (bytes `[4096*b, 4096*b+4096)`) is
   `SHAKE128(b"LTFS" || be64(token) || be64(b)).digest(4096)`.
2. Then, for every chunk index `i`, the 32 bytes at offset `4194304*i` are
   replaced by the **tag** `b"LTAG" || be64(token) || be64(i) ||
   SHAKE128(b"LTAGCHK" || be64(token) || be64(i)).digest(12)`.

The evaluator computes the same stream independently, and it uses tags found at
offset 0 of chunk replica files (`volume-layout.md`) to attribute raw volume bytes
to files. The reference implementation is `sdk/python/lattice/content.py`.
