# Halyard uses the same public tools as S11. Import the S13 client libraries
# and vocabulary at the default paths in toolchains.lock.json.
FROM docker.io/congraaa/infracraftbench@sha256:5f08305d63a7460c852573f6f103e5095700c9d89321a2787c48bec707bf7464 AS runtime
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
COPY --from=runtime /opt/s13/lib/libsimaccel.so /opt/s13/lib/libsimtok.so /opt/infracraftbench/lib/
COPY --from=runtime /opt/s13/simaccel/simtok/vocab/simtok-v0.merges /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib \
    INFRACRAFTBENCH_LIB_DIR=/opt/infracraftbench/lib \
    HALYARD_SIMTOK_MERGES=/opt/infracraftbench/share/simtok-v0.merges
RUN set -eu; for tool in go cargo rustc cc ar node tsc python3; do command -v "$tool"; done; \
    test ! -e /opt/s13/simaccel/oracle
WORKDIR /app
COPY app/ /app/
