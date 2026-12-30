# Trusted S14 simulator and evaluator image (s14-runtime-78f13b6f).
# The participant uses a separate toolchain image. driver.py exports only the
# client libraries and vocabulary for its read-only /opt/infracraftbench mount.
#
# The build context holds this file and simaccel/, the simulator sources as one tree:
#   - infrastructure/simaccel of the checkout, without the output of a build made inside it;
#   - the three files of tests/runtime/simaccel copied over it, which are this task's changes to the
#     simulator (client/Makefile, daemon/internal/dev/load.go, daemon/internal/weights/catalog.go);
#   - the checkout's LICENSE at the top of the tree, where client/Makefile installs it from.
# driver.py (prepare_runtime) assembles this context and builds the image when the tag
# infracraftbench-s14-runtime:single-host-v1-native does not exist. TOOLCHAIN_IMAGE names the toolchain image.
ARG TOOLCHAIN_IMAGE=infracraftbench-build:dev
FROM ${TOOLCHAIN_IMAGE}
COPY simaccel /build/simaccel
RUN set -eux; go version; rustc --version; node --version; \
    command -v tsc || npm install --global typescript@5.9.3
RUN set -eux; cd /build/simaccel; \
    make -C client install; make -C simtok; \
    install -d /opt/infracraftbench/bin /opt/infracraftbench/share; \
    install simtok/build/libsimtok.so /opt/infracraftbench/lib/; \
    install -m 0644 simtok/vocab/simtok-v0.merges /opt/infracraftbench/share/; \
    make -C daemon /build/simaccel/daemon/bin/simaccel-daemon /build/simaccel/daemon/bin/simaccel-control; \
    install daemon/bin/simaccel-daemon daemon/bin/simaccel-control /opt/infracraftbench/bin/; ldconfig; \
    rm -rf /build/simaccel
COPY simaccel /build/simaccel
RUN set -eux; cd /build/simaccel; \
    make -C oracle build/libsimaccel.so; \
    install -d /opt/s14-oracle; \
    cp -a oracle/simaccel_oracle /opt/s14-oracle/; \
    install oracle/build/libsimaccel.so /opt/s14-oracle/libsimaccel_core.so; \
    install simtok/python/simtok.py /opt/s14-oracle/; \
    rm -rf /build/simaccel
ENV SIMACCEL_LIB=/opt/s14-oracle/libsimaccel_core.so \
    SIMACCEL_SIMTOK_DIR=/opt/s14-oracle \
    SIMACCEL_VOCAB=/opt/infracraftbench/share/simtok-v0.merges \
    SIMTOK_LIB=/opt/infracraftbench/lib/libsimtok.so
