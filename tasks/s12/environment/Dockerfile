# The build and public self-tests need the client libraries and vocabulary.
# The complete runtime also contains the device core, daemon and control tool.
ARG ICB_S12_ASSETS=docker.io/congraaa/infracraftbench:s12-assets-v1-20261204-afac6c1d
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7

FROM ${ICB_S12_ASSETS} AS runtime
FROM ${ICB_TOOLCHAIN}
COPY --from=runtime /infracraftbench-assets/runtime/lib/libsimaccel.so /infracraftbench-assets/runtime/lib/libsimtok.so /opt/infracraftbench/lib/
COPY --from=runtime /infracraftbench-assets/runtime/share/simtok-v0.merges /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib
RUN test ! -e /opt/infracraftbench/lib/libsimaccel_core.so && \
    test ! -e /opt/infracraftbench/bin/simaccel-daemon && test ! -e /opt/infracraftbench/bin/simaccel-control
WORKDIR /app
COPY app/ /app/
