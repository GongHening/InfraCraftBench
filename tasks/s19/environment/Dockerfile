# Environment of task S19: the starting tree at /app with the tools its build needs.
# The base is the task's runtime image (s19-runtime in the catalog). The grader runs
# build.sh and selftest.sh of a submission in this image and starts every node of the graded topology
# from it, so the agent works with the grader's Go, C++ and Python toolchain and its frozen PyTorch.
ARG ICB_S19_RUNTIME=docker.io/congraaa/infracraftbench:s19-runtime-31bacd4a

FROM ${ICB_S19_RUNTIME}
WORKDIR /app
COPY app/ /app/
