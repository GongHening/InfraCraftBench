# Base of every InfraCraftBench grader image (Dockerfile in this directory).
#
# It fixes the environment of the grading programs that run outside the task's containers (the launcher,
# the supervisor and the adapter), so that a grading host needs nothing but a Docker engine: Ubuntu 22.04,
# CPython 3.10.12 with PyYAML, jsonschema and Jinja2 from the distribution, the Docker CLI 29.1.3, sudo,
# and the system tools the graders call (iproute2, iptables, tcpdump, strace, binutils, a C compiler,
# e2fsprogs, FUSE, util-linux). A grader that needs more brings it itself: Ubuntu packages through its
# grader.apt, anything else from the images of its task.
# The Ubuntu image is pinned by digest and the Docker CLI by checksum; the build fails when the
# distribution's python3 is not the declared version. The published image is referenced by digest from
# base.ref.
ARG UBUNTU=ubuntu:22.04@sha256:b000e69a50ff940390233025e7a337fb8469b509e2334fa4d018ac30f3e18cdb
FROM ${UBUNTU}
ARG DEBIAN_FRONTEND=noninteractive
ARG PYTHON_VERSION=3.10.12
ARG DOCKER_VERSION=29.1.3
ARG DOCKER_SHA256=c019c608ba2bb009dd673f3230e4d743f36a78d36166c6c2444c05d0aa9ff0d9
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl sudo git patch rsync tar gzip bzip2 xz-utils zstd unzip file less jq \
      python3 python3-yaml python3-jsonschema python3-jinja2 python3-venv \
      procps psmisc util-linux kmod lsof \
      iproute2 iptables nftables ethtool tcpdump netcat-openbsd iputils-ping \
      strace binutils gcc libc6-dev make \
      e2fsprogs fuse3 openssl \
 && rm -rf /var/lib/apt/lists/* \
 && test "$(python3 -c 'import platform; print(platform.python_version())')" = "$PYTHON_VERSION"
# The client only, at the path the docker-ce-cli package uses on a host. A grader that hands the client
# to one of its containers copies it under the output directory first: the engine resolves a bind-mount
# source on the host, where this file need not exist.
RUN curl -fsSL -o /tmp/docker.tgz "https://download.docker.com/linux/static/stable/x86_64/docker-${DOCKER_VERSION}.tgz" \
 && echo "${DOCKER_SHA256}  /tmp/docker.tgz" | sha256sum -c - \
 && tar -xzf /tmp/docker.tgz -C /usr/bin --strip-components=1 docker/docker \
 && rm /tmp/docker.tgz \
 && mkdir -p /opt/infracraftbench/grader \
 && { . /etc/os-release; echo "os: $PRETTY_NAME"; \
      echo "python: $(python3 -c 'import platform; print(platform.python_version())') ($(readlink -f /usr/bin/python3))"; \
      python3 -c 'import yaml, jsonschema, jinja2; print("pyyaml:", yaml.__version__); print("jsonschema:", jsonschema.__version__); print("jinja2:", jinja2.__version__)'; \
      echo "docker cli: $(docker --version)"; echo "iptables: $(iptables --version)"; echo "sudo: $(sudo --version | head -1)"; \
      echo "gcc: $(gcc --version | head -1)"; echo "tcpdump: $(tcpdump --version 2>&1 | head -1)"; \
    } > /opt/infracraftbench/grader/versions.txt \
 && cat /opt/infracraftbench/grader/versions.txt
LABEL org.infracraftbench.grader.base="ubuntu-22.04 python-${PYTHON_VERSION} docker-cli-${DOCKER_VERSION}"
