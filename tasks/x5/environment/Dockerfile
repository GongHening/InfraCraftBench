# Environment of task X5: the starting tree at /app with the tools its build needs.
# The base is the published toolchain image (toolchain-abd627d7 in tests/release.json). In grading it has
# three roles: a submission's clients are built in it (build.sh --clients-only), the platform image is built
# on top of it (deploy/Platform.Dockerfile), and the evaluator's containers and the training ranks run on it.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
WORKDIR /app
COPY app/ /app/
