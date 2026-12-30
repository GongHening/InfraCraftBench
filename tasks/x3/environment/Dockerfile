# Environment of task X3: the starting tree at /app with the tools its build needs.
# The base is the builder image of the grading (x3-builder in the catalog): the grader
# runs a submission's `build.sh all` and `build.sh sdk`, its deployment client and its SDK programs in
# this image, so the agent works with the grader's Python, Go, Node.js and kubectl.
ARG ICB_X3_BUILDER=docker.io/congraaa/infracraftbench:x3-builder-cdfcba6f

FROM ${ICB_X3_BUILDER}
WORKDIR /app
COPY app/ /app/
