# Environment of task S11: the starting tree at /app with the tools its build needs.
#
# The base is the build image of the grading (toolchain in the catalog). The grader builds
# a submission in it with "bash build.sh", without network, so it holds the tools that app/build.sh asks
# for: Rust, a C compiler with ar, Go, Node with tsc and Python 3.
#
# build.sh links the engine against the SimAccel client library and the tokenizer library under
# /opt/infracraftbench/lib, and the built engine reads the vocabulary /opt/infracraftbench/share/simtok-v0.merges.
# In grading these three files are built from infrastructure/simaccel in every run and mounted into the
# containers that build a submission or run its services, so no published image holds the grader's own
# files. Here the two directories come from the task's node image (s11-node in
# task.toml), which by its recipe tests/runtime/node.Dockerfile holds them and sets the same
# LD_LIBRARY_PATH.
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7
ARG ICB_S11_NODE=docker.io/congraaa/infracraftbench:s11-node-3bb75021

FROM ${ICB_S11_NODE} AS donor_s11_node
FROM ${ICB_TOOLCHAIN}
COPY --from=donor_s11_node \
     /opt/infracraftbench/lib/ /opt/infracraftbench/lib/
COPY --from=donor_s11_node \
     /opt/infracraftbench/share/ /opt/infracraftbench/share/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib
WORKDIR /app
COPY app/ /app/
