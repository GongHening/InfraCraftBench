# Build tools as in S11. Import only the public client libraries and vocabulary
# from the S14 runtime. Its grader oracle and simulator stay outside the agent image.
ARG ICB_S14_RUNTIME=docker.io/congraaa/infracraftbench:s14-runtime-78f13b6f
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7

FROM ${ICB_S14_RUNTIME} AS runtime
FROM ${ICB_TOOLCHAIN}
COPY --from=runtime /opt/infracraftbench/lib/libsimaccel.so /opt/infracraftbench/lib/libsimtok.so /opt/infracraftbench/lib/
COPY --from=runtime /opt/infracraftbench/share/simtok-v0.merges /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib \
    SIMACCEL_VOCAB=/opt/infracraftbench/share/simtok-v0.merges \
    SIMTOK_LIB=/opt/infracraftbench/lib/libsimtok.so
RUN set -eu; for tool in go cargo rustc cc ar node tsc python3; do command -v "$tool"; done; \
    test ! -e /opt/s14-oracle
WORKDIR /app
COPY app/ /app/
