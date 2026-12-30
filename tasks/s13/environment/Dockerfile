# Halyard uses the same public tools as S11. Import the S13 client libraries
# and vocabulary at the default paths in toolchains.lock.json.
ARG ICB_S13_RUNTIME=docker.io/congraaa/infracraftbench:s13-runtime-5f08305d
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7

FROM ${ICB_S13_RUNTIME} AS runtime
FROM ${ICB_TOOLCHAIN}
COPY --from=runtime /opt/s13/lib/libsimaccel.so /opt/s13/lib/libsimtok.so /opt/infracraftbench/lib/
COPY --from=runtime /opt/s13/simaccel/simtok/vocab/simtok-v0.merges /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib \
    INFRACRAFTBENCH_LIB_DIR=/opt/infracraftbench/lib \
    HALYARD_SIMTOK_MERGES=/opt/infracraftbench/share/simtok-v0.merges
RUN set -eu; for tool in go cargo rustc cc ar node tsc python3; do command -v "$tool"; done; \
    test ! -e /opt/s13/simaccel/oracle
WORKDIR /app
COPY app/ /app/
