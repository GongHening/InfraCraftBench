# The build and public self-tests need the client libraries and vocabulary.
# The complete runtime also contains the device core, daemon and control tool.
FROM docker.io/congraaa/infracraftbench@sha256:afac6c1d5e7b143ed0097c69365c136fd41bdcbc9867cb9fa1c4b016475efb9b AS runtime
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
COPY --from=runtime /infracraftbench-assets/runtime/lib/libsimaccel.so /infracraftbench-assets/runtime/lib/libsimtok.so /opt/infracraftbench/lib/
COPY --from=runtime /infracraftbench-assets/runtime/share/simtok-v0.merges /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib
RUN test ! -e /opt/infracraftbench/lib/libsimaccel_core.so && \
    test ! -e /opt/infracraftbench/bin/simaccel-daemon && test ! -e /opt/infracraftbench/bin/simaccel-control
WORKDIR /app
COPY app/ /app/
