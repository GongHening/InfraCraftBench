# Build tools as in S11. Import only the public client libraries and vocabulary
# from the S14 runtime. Its grader oracle and simulator stay outside the agent image.
FROM docker.io/congraaa/infracraftbench@sha256:78f13b6f878a3816b10829f511770cf61c6ad267d029ef2a9219a3261cd79e5c AS runtime
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
COPY --from=runtime /opt/infracraftbench/lib/libsimaccel.so /opt/infracraftbench/lib/libsimtok.so /opt/infracraftbench/lib/
COPY --from=runtime /opt/infracraftbench/share/simtok-v0.merges /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib \
    SIMACCEL_VOCAB=/opt/infracraftbench/share/simtok-v0.merges \
    SIMTOK_LIB=/opt/infracraftbench/lib/libsimtok.so
RUN set -eu; for tool in go cargo rustc cc ar node tsc python3; do command -v "$tool"; done; \
    test ! -e /opt/s14-oracle
WORKDIR /app
COPY app/ /app/
