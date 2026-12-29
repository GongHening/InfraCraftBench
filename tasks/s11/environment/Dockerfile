# Environment of task S11: the starting tree at /app with the tools its build needs.
#
# The base is the build image of the grading (toolchain-abd627d7 in tests/release.json). The grader builds
# a submission in it with "bash build.sh", without network, so it holds the tools that app/build.sh asks
# for: Rust, a C compiler with ar, Go, Node with tsc and Python 3.
#
# build.sh links the engine against the SimAccel client library and the tokenizer library under
# /opt/infracraftbench/lib, and the built engine reads the vocabulary /opt/infracraftbench/share/simtok-v0.merges.
# In grading these three files are built from shared/simaccel in every run and mounted into the
# containers that build a submission or run its services, so no published image holds the grader's own
# files. Here the two directories come from the task's node image (s11-node-3bb75021 in
# tests/release.json), which by its recipe tests/image/node.Dockerfile holds them and sets the same
# LD_LIBRARY_PATH.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
COPY --from=docker.io/congraaa/infracraftbench@sha256:3bb750216ab75a853cef516e29999982f6ee9e5b6a1d8a76bd0f6ee02c04821c \
     /opt/infracraftbench/lib/ /opt/infracraftbench/lib/
COPY --from=docker.io/congraaa/infracraftbench@sha256:3bb750216ab75a853cef516e29999982f6ee9e5b6a1d8a76bd0f6ee02c04821c \
     /opt/infracraftbench/share/ /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib
WORKDIR /app
COPY app/ /app/
