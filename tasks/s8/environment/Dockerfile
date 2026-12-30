# Environment of task S8: the starting tree at /app with the tools its build needs.
# The base image is the toolchain image in the catalog (toolchain). The grader builds a
# submission in it, runs the native checks in it and starts every node of the topology from it.
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7

FROM ${ICB_TOOLCHAIN}
WORKDIR /app
COPY app/ /app/
