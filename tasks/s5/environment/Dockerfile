# Environment of task S5: the starting tree at /app with the tools its build needs.
# The base is the published toolchain image "toolchain" in the catalog. The grader builds a
# submission in this image and runs every Tidewater role and its own evaluators in it, so the agent works
# with the compilers and interpreters that grading uses.
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7

FROM ${ICB_TOOLCHAIN}
WORKDIR /app
COPY app/ /app/
