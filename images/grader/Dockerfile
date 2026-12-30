# Common grading environment. The checkout supplies the runner and task at run time.
ARG UBUNTU=ubuntu:22.04
ARG DOCKER_CLI=docker:29-cli
FROM ${DOCKER_CLI} AS client
FROM ${UBUNTU}
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl sudo git patch rsync tar gzip bzip2 xz-utils zstd unzip file less jq \
      python3 python3-yaml python3-jsonschema python3-jinja2 python3-venv python3-tomli \
      procps psmisc util-linux kmod lsof \
      iproute2 iptables nftables ethtool tcpdump netcat-openbsd iputils-ping \
      strace binutils gcc libc6-dev make \
      e2fsprogs fuse3 openssl libfuse3-dev time openssh-client \
 && rm -rf /var/lib/apt/lists/*
COPY --from=client /usr/local/bin/docker /usr/bin/docker
RUN mkdir -p /opt/infracraftbench/grader \
 && { . /etc/os-release; echo "os: $PRETTY_NAME"; \
      echo "python: $(python3 -c 'import platform; print(platform.python_version())') ($(readlink -f /usr/bin/python3))"; \
      python3 -c 'import yaml, jsonschema, jinja2; print("pyyaml:", yaml.__version__); print("jsonschema:", jsonschema.__version__); print("jinja2:", jinja2.__version__)'; \
      echo "docker cli: $(docker --version)"; echo "iptables: $(iptables --version)"; echo "sudo: $(sudo --version | head -1)"; \
      echo "gcc: $(gcc --version | head -1)"; echo "tcpdump: $(tcpdump --version 2>&1 | head -1)"; \
    } > /opt/infracraftbench/grader/versions.txt \
 && cat /opt/infracraftbench/grader/versions.txt
# The host command overrides this with the current checkout's entry point.
CMD ["cat", "/opt/infracraftbench/grader/versions.txt"]
