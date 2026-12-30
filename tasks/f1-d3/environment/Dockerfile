# Environment of task F1-D3: the task documents at /task and an empty work tree at /workspace, with the
# tools the build of a submission needs.
# The base is the published build image (build in the catalog). Grading runs
# `deploy.sh build` of a submission in a container of that image, so the agent has the same toolchains.
ARG ICB_BUILD=docker.io/congraaa/infracraftbench:toolchain-1f02c236

FROM ${ICB_BUILD}
COPY task/ /task/
# The instruction names /workspace as the place to work in. /app is the same directory: the standard
# solution/solve.sh writes to /app when it is given no directory.
RUN mkdir /workspace && ln -s /workspace /app
WORKDIR /workspace
