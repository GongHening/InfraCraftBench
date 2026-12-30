ARG RUNTIME_IMAGE
FROM ${RUNTIME_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends build-essential strace \
 && rm -rf /var/lib/apt/lists/*
COPY go /usr/local/go
COPY kubectl /usr/local/bin/kubectl
RUN chmod -R a+rX /usr/local/go
ENV PATH=/usr/local/go/bin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off CGO_ENABLED=0
RUN groupadd -g 21101 x3build && useradd --create-home --uid 21101 --gid 21101 x3build \
 && go version && kubectl version --client && strace -V
