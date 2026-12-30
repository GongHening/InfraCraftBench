# Evaluator image of F3-D2: the F3 runtime image plus the idfs fault volume.
#
# A grading run (tasks/f3-d2/tests/test.sh) starts one container of this image for the evaluator role. Of the
# image it uses
#   /opt/infracraftbench/f3rt/venv       the frozen interpreter, which runs the native grader and the replay oracle
#   /opt/idd/runtime-lock.json       the f3-runtime-v1 lock
#   /datasets/corpus-v1              the corpus
#   /opt/infracraftbench/f3rt/bin/idfs   the fault volume, which the run copies out and the observer runs outside
#                                    the containers
# Everything but idfs comes from the runtime image (images/training/Dockerfile). idfs is built from
# infrastructure with the Go release pinned in images/training/pins.env; the pins and the download helper are
# those the runtime image carries in /opt/infracraftbench/build.
#
# Build it with the repository root as context, after the runtime image:
#
#   docker build --file tasks/f3-d2/tests/runtime/evaluator.Dockerfile \
#       --build-arg RUNTIME_IMAGE=f3-runtime --tag f3-d2-evaluator .
#
# The published evaluator also holds systemd, PRoot and a copy of the repository. This recipe
# omits the unused files. Set CB_F3D2_GRADER_IMAGE to a local build to try it.
ARG RUNTIME_IMAGE
FROM ${RUNTIME_IMAGE} AS idfs
RUN set -eu; . /opt/infracraftbench/build/pins.env; \
    sh /opt/infracraftbench/build/fetch.sh "https://dl.google.com/go/go${GO_TOOLS_VERSION}.linux-amd64.tar.gz" \
        "$GO_TOOLS_SHA256" /tmp/go.tar.gz; \
    tar -C /usr/local -xzf /tmp/go.tar.gz; \
    rm /tmp/go.tar.gz
COPY infrastructure /src/tools
RUN set -eu; cd /src/tools; \
    CGO_ENABLED=0 GOTOOLCHAIN=local GOFLAGS=-mod=readonly /usr/local/go/bin/go build -o /out/idfs ./fault-injection/idfs

FROM ${RUNTIME_IMAGE} AS evaluator
COPY --from=idfs /out/idfs /opt/infracraftbench/f3rt/bin/idfs
RUN chmod 0755 /opt/infracraftbench/f3rt/bin/idfs
LABEL org.infracraftbench.image="f3-d2-evaluator"
