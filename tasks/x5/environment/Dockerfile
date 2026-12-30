# Environment of task X5: the starting tree at /app with the tools its build needs.
# The base is the published toolchain image (toolchain in the catalog). In grading it has
# three roles: a submission's clients are built in it (build.sh --clients-only), the platform image is built
# on top of it (deploy/Platform.Dockerfile), and the evaluator's containers and the training ranks run on it.
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7

FROM ${ICB_TOOLCHAIN}
WORKDIR /app
COPY app/ /app/
