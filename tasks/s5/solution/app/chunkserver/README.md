<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# tidechunk

C++17 chunk server: `tidechunk --inventory FILE --node ID`. It stores replica and fragment
containers under `<data_dir>/tdc` (`../task/interfaces/container-format.md`), fans client uploads
out to the other replicas and serves ranged reads with block-CRC verification. For the metadata
primary it encodes stripes, restores and repairs containers and deletes them. It refuses commands of
an epoch below the highest one it has seen, which it keeps in `<data_dir>/max-epoch`.

* `src/http.*` — blocking HTTP/1.1 server and client (one request per connection).
* `src/store.*`, `src/container.*` — container files and the 128-byte `TDWC` header.
* `src/gf256.*`, `src/rs.*` — the RS(6,3) codec (`../task/interfaces/rs-codec.md`).
* `src/server.cc` — request handlers of both listeners, epoch fencing, background pacing, heartbeats.
* `src/scrub.cc` — periodic verification of all containers and corruption alerts.

`make` builds `../bin/tidechunk` and `../bin/tidechunk-unit-tests`. No third-party libraries.
