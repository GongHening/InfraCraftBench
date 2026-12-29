# Environment of task S3: the starting tree at /app with the tools its build needs.
# The base is the task's toolchain image (toolchain-abd627d7 in tests/release.json). The grader runs
# `deploy.sh build` of a submission in this image without network and starts the six node containers
# from it, so /app is built here with the toolchain it is graded with.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
WORKDIR /app
COPY app/ /app/
