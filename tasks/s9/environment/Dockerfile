# Environment of task S9: the starting tree at /app with the tools its build needs.
# The base is the published toolchain image "build" in the catalog. The grader builds a
# submission in this image without network and runs every Bramble role, the loader probes and its own
# evaluator programs in it, so the agent works with the compilers and the interpreter that grading uses.
ARG ICB_BUILD=docker.io/congraaa/infracraftbench:toolchain-1f02c236

FROM ${ICB_BUILD}
WORKDIR /app
COPY app/ /app/
