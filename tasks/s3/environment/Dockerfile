# Environment of task S3: the starting tree at /app with the tools its build needs.
# The base is the task's toolchain image (toolchain in the catalog). The grader runs
# `deploy.sh build` of a submission in this image without network and starts the six node containers
# from it, so /app is built here with the toolchain it is graded with.
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7

FROM ${ICB_TOOLCHAIN}
WORKDIR /app
COPY app/ /app/
