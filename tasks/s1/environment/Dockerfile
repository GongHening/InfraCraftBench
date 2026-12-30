# Environment of task S1: the starting tree at /app with the tools its build needs.
# The base is the task's toolchain image (image catalog, s1-toolchain). The grader builds a
# submission on it without network (tests/runtime/Containerfile) and builds its own evaluator image on it too
# (tests/runtime/Evaluatorfile), so /app is developed with the toolchain and the RocksDB library it is graded with.
ARG ICB_S1_TOOLCHAIN=docker.io/congraaa/infracraftbench:s1-toolchain-ff59d88f

FROM ${ICB_S1_TOOLCHAIN}
WORKDIR /app
COPY app/ /app/
