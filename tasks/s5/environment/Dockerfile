# Environment of task S5: the starting tree at /app with the tools its build needs.
# The base is the published toolchain image "toolchain-abd627d7" of tests/release.json. The grader builds a
# submission in this image and runs every Tidewater role and its own evaluators in it, so the agent works
# with the compilers and interpreters that grading uses.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
WORKDIR /app
COPY app/ /app/
