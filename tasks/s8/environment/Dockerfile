# Environment of task S8: the starting tree at /app with the tools its build needs.
# The base image is the toolchain image of tests/release.json (toolchain-abd627d7). The grader builds a
# submission in it, runs the native checks in it and starts every node of the topology from it.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
WORKDIR /app
COPY app/ /app/
