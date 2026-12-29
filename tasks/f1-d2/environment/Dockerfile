# Environment of task F1-D2: the task documents at /task and an empty work tree at /workspace, with the
# tools the build of a submission needs.
# The base is the published build image (toolchain-1f02c236 in tests/release.json). Grading runs
# `deploy.sh build` of a submission in a container of that image, so the agent has the same toolchains.
FROM docker.io/congraaa/infracraftbench@sha256:1f02c23605d9636a81661571da7f7ad67d6149448b27955a1d16f953cfd7c20b
COPY task/ /task/
# The instruction names /workspace as the place to work in. /app is the same directory: the standard
# solution/solve.sh writes to /app when it is given no directory.
RUN mkdir /workspace && ln -s /workspace /app
WORKDIR /workspace
