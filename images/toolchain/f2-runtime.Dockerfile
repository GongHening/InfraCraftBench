# Derive the exact Java/Node runtimes from the submission build image.
ARG BUILD_IMAGE=infracraftbench-build:dev
FROM ${BUILD_IMAGE} AS toolchains
RUN "$JAVA_HOME/bin/jlink" --add-modules java.se,jdk.unsupported,jdk.crypto.ec,jdk.charsets,jdk.management,jdk.naming.dns,jdk.naming.rmi,jdk.zipfs --strip-debug \
    --no-header-files --no-man-pages --output /opt/java-runtime \
 && rm -f /opt/java-runtime/bin/javac /opt/java-runtime/bin/javadoc /opt/java-runtime/bin/javap \
           /opt/java-runtime/bin/jdeps /opt/java-runtime/bin/jlink /opt/java-runtime/bin/jmod /opt/java-runtime/bin/jshell

FROM ubuntu:22.04 AS node
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 curl ca-certificates procps psmisc iproute2 \
    libstdc++6 zlib1g libssl3 libzstd1 liblz4-1 libsnappy1v5 libffi8 \
 && rm -rf /var/lib/apt/lists/* \
 && useradd -u 1000 -M -d /tmp -s /bin/bash sut
COPY --from=toolchains /usr/local/node/bin/node /usr/local/bin/node
COPY --from=toolchains /opt/java-runtime /opt/java-runtime
RUN ln -s /opt/java-runtime/bin/java /usr/local/bin/java
ENV JAVA_HOME=/opt/java-runtime PATH=/opt/java-runtime/bin:/usr/local/bin:/usr/bin:/bin LANG=C.UTF-8

FROM node AS sdk
ENV HOME=/tmp
CMD ["sleep", "infinity"]
