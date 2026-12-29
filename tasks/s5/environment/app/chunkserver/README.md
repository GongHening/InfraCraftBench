<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# tidechunk

C++17 chunk server: `tidechunk --inventory FILE --node ID`. It stores replica and fragment
containers under `<data_dir>/tdc` (`../task/interfaces/container-format.md`), fans client uploads
out to the other replicas, serves ranged reads with block-CRC verification, and runs the 1.4
`ec-migrate` prototype's encode/reconstruct endpoints and a replica scrubber.

* `src/http.*` — blocking HTTP/1.1 server and client (one request per connection).
* `src/store.*`, `src/container.*` — container files and the 128-byte `TDWC` header.
* `src/gf256.*`, `src/rs.*` — the prototype Reed-Solomon codec.
* `src/server.cc`, `src/scrub.cc` — request handlers, heartbeats and the scrubber.

`make` builds `../bin/tidechunk` and `../bin/tidechunk-unit-tests`. No third-party libraries.
