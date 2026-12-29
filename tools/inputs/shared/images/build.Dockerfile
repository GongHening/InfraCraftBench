# Submission build toolchains for the F1 grading backend.
FROM ubuntu:22.04

ARG DEBIAN_FRONTEND=noninteractive
ENV LANG=C.UTF-8 LC_ALL=C.UTF-8 TZ=UTC

RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential clang lld llvm cmake ninja-build meson pkg-config autoconf automake libtool \
      git curl wget ca-certificates xz-utils zip unzip bzip2 zstd file jq less vim-tiny nano tree \
      procps psmisc iproute2 iputils-ping netcat-openbsd lsof strace gdb time bc sudo tini \
      python3 python3-venv python3-pip python3-dev \
      libssl-dev zlib1g-dev libzstd-dev liblz4-dev libsnappy-dev libffi-dev \
      openjdk-21-jdk-headless protobuf-compiler ripgrep fd-find \
 && rm -rf /var/lib/apt/lists/*

# Go (go.dev, sha256 from go.dev/dl/?mode=json)
ARG GO_VERSION=1.27.2
ARG GO_SHA256=ecbadb99091a3f46e31f5f934b068b1864eafa7995211b39eaddf76996045fe5
RUN curl -fsSL -o /tmp/go.tgz https://go.dev/dl/go${GO_VERSION}.linux-amd64.tar.gz \
 && echo "${GO_SHA256}  /tmp/go.tgz" | sha256sum -c - \
 && tar -C /usr/local -xzf /tmp/go.tgz && rm /tmp/go.tgz

# Rust (rustup, pinned toolchain)
ENV RUSTUP_HOME=/usr/local/rustup CARGO_HOME=/usr/local/cargo
ARG RUST_VERSION=1.99.0
RUN curl -fsSL -o /tmp/rustup-init https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init \
 && chmod +x /tmp/rustup-init \
 && /tmp/rustup-init -y --no-modify-path --profile minimal --default-toolchain ${RUST_VERSION} -c rustfmt -c clippy \
 && rm /tmp/rustup-init && chmod -R a+rX ${RUSTUP_HOME} ${CARGO_HOME}

# Node.js LTS (nodejs.org, SHASUMS256), pnpm and yarn through corepack, TypeScript
ARG NODE_VERSION=24.21.0
RUN curl -fsSL -o /tmp/node.tar.xz https://nodejs.org/dist/v${NODE_VERSION}/node-v${NODE_VERSION}-linux-x64.tar.xz \
 && curl -fsSL https://nodejs.org/dist/v${NODE_VERSION}/SHASUMS256.txt \
      | grep " node-v${NODE_VERSION}-linux-x64.tar.xz\$" | sed 's# *node-v.*#  /tmp/node.tar.xz#' | sha256sum -c - \
 && mkdir -p /usr/local/node && tar -C /usr/local/node --strip-components=1 -xJf /tmp/node.tar.xz && rm /tmp/node.tar.xz
ENV PATH=/usr/local/node/bin:${PATH} COREPACK_HOME=/usr/local/corepack
RUN corepack enable && corepack prepare pnpm@10 --activate && corepack prepare yarn@4 --activate \
 && npm install -g typescript@5 && npm cache clean --force && chmod -R a+rX /usr/local/corepack

# Maven and Gradle (official archives, checksums from apache.org and gradle.org)
ARG MAVEN_VERSION=3.9.16
ARG GRADLE_VERSION=9.8.1
ARG GRADLE_SHA256=dce76f55f8e251a3a1f130eb120f30b3d271de2b76c9b0729d316b5a1b6dc01f
RUN curl -fsSL -o /tmp/maven.tgz https://dlcdn.apache.org/maven/maven-3/${MAVEN_VERSION}/binaries/apache-maven-${MAVEN_VERSION}-bin.tar.gz \
 && echo "$(curl -fsSL https://dlcdn.apache.org/maven/maven-3/${MAVEN_VERSION}/binaries/apache-maven-${MAVEN_VERSION}-bin.tar.gz.sha512 | cut -d' ' -f1)  /tmp/maven.tgz" | sha512sum -c - \
 && mkdir -p /opt/maven && tar -C /opt/maven --strip-components=1 -xzf /tmp/maven.tgz && rm /tmp/maven.tgz \
 && curl -fsSL -o /tmp/gradle.zip https://services.gradle.org/distributions/gradle-${GRADLE_VERSION}-bin.zip \
 && echo "${GRADLE_SHA256}  /tmp/gradle.zip" | sha256sum -c - \
 && unzip -q /tmp/gradle.zip -d /opt && mv /opt/gradle-${GRADLE_VERSION} /opt/gradle && rm /tmp/gradle.zip

# uv (astral-sh/uv release asset and its .sha256)
ARG UV_VERSION=0.13.0
ARG UV_SHA256=1468ebd5a5541121837c5a2817b9972ba6090fa6caa3d142620850a47fb75154
RUN curl -fsSL -o /tmp/uv.tgz https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/uv-x86_64-unknown-linux-gnu.tar.gz \
 && echo "${UV_SHA256}  /tmp/uv.tgz" | sha256sum -c - \
 && tar -C /usr/local/bin --strip-components=1 -xzf /tmp/uv.tgz && rm /tmp/uv.tgz

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 \
    PATH=/usr/local/go/bin:/usr/local/cargo/bin:/opt/maven/bin:/opt/gradle/bin:${PATH} \
    GOTOOLCHAIN=local RUSTUP_AUTO_INSTALL=0 COREPACK_ENABLE_NETWORK=0 UV_PYTHON_DOWNLOADS=never

# Unprivileged build user. The grader sets --user to the submission directory owner.
RUN useradd -m -u 20013 -s /bin/bash builder

# Record the build toolchain versions for evaluation provenance.
ARG CB_IMAGE_TAG=dev
RUN mkdir -p /opt/infracraftbench && { \
      echo "image: infracraftbench-build ${CB_IMAGE_TAG}"; \
      echo "os: $(. /etc/os-release; echo $PRETTY_NAME)"; \
      echo "gcc: $(gcc -dumpfullversion)"; echo "clang: $(clang -dumpversion)"; echo "cmake: $(cmake --version | head -1)"; \
      echo "go: $(go version)"; echo "rust: $(rustc --version)"; echo "cargo: $(cargo --version)"; \
      echo "node: $(node --version)"; echo "npm: $(npm --version)"; echo "pnpm: $(pnpm --version)"; echo "yarn: $(yarn --version)"; \
      echo "tsc: $(tsc --version)"; echo "java: $(java -version 2>&1 | head -1)"; \
      echo "maven: $(mvn -v 2>/dev/null | head -1)"; echo "gradle: $(gradle --version 2>/dev/null | grep '^Gradle')"; \
      echo "python: $(python3 --version)"; echo "pip: $(pip3 --version | cut -d' ' -f1-2)"; echo "uv: $(uv --version)"; \
      echo "protoc: $(protoc --version)"; \
    } > /opt/infracraftbench/toolchains.txt && cat /opt/infracraftbench/toolchains.txt

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash"]
