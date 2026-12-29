# Evaluator image of F3-D2: the F3 runtime image plus the idfs fault volume.
#
# A grading run (tasks/f3-d2/tests/run) starts one container of this image for the evaluator role. Of the
# image it uses
#   /opt/infracraftbench/f3rt/venv       the frozen interpreter, which runs the native grader and the replay oracle
#   /opt/idd/runtime-lock.json       the f3-runtime-v1 lock
#   /datasets/corpus-v1              the corpus
#   /opt/infracraftbench/f3rt/bin/idfs   the fault volume, which the run copies out and the observer runs outside
#                                    the containers
# Everything but idfs comes from the runtime image (shared/f3/runtime.Dockerfile). idfs is built from
# shared/f1-tools with the Go release pinned in shared/pins.env; the pins and the download helper are
# those the runtime image carries in /opt/infracraftbench/build.
#
# Build it with the repository root as context, after the runtime image:
#
#   docker build --file tasks/f3-d2/tests/image/evaluator.Dockerfile \
#       --build-arg RUNTIME_IMAGE=f3-runtime --tag f3-d2-evaluator .
#
# The published image that tasks/f3-d2/tests/run pins (tag f3-d2-grader-13d743b8) also holds systemd, PRoot
# and a copy of the repository, which a grading run does not use and this recipe leaves out. An image built
# from this file has another image ID: pin it in tasks/f3-d2/tests/run and tasks/f3-d2/tests/release.json and
# verify the reference with it first.
ARG RUNTIME_IMAGE
FROM ${RUNTIME_IMAGE} AS idfs
RUN set -eu; . /opt/infracraftbench/build/pins.env; \
    sh /opt/infracraftbench/build/fetch.sh "https://dl.google.com/go/go${GO_TOOLS_VERSION}.linux-amd64.tar.gz" \
        "$GO_TOOLS_SHA256" /tmp/go.tar.gz; \
    tar -C /usr/local -xzf /tmp/go.tar.gz; \
    rm /tmp/go.tar.gz
COPY shared/f1-tools /src/tools
RUN set -eu; cd /src/tools; \
    CGO_ENABLED=0 GOTOOLCHAIN=local GOFLAGS=-mod=readonly /usr/local/go/bin/go build -o /out/idfs ./cmd/idfs

FROM ${RUNTIME_IMAGE} AS evaluator
COPY --from=idfs /out/idfs /opt/infracraftbench/f3rt/bin/idfs
RUN chmod 0755 /opt/infracraftbench/f3rt/bin/idfs
LABEL org.infracraftbench.image="f3-d2-evaluator"
