# Environment of task X3: the starting tree at /app with the tools its build needs.
# The base is the builder image of the grading (x3-builder-cdfcba6f in tests/release.json): the grader
# runs a submission's `build.sh all` and `build.sh sdk`, its deployment client and its SDK programs in
# this image, so the agent works with the grader's Python, Go, Node.js and kubectl.
FROM docker.io/congraaa/infracraftbench@sha256:cdfcba6fe3affb7aa157d9ba81c7d93ee1a9de74c4debfa695777d12571392b1
WORKDIR /app
COPY app/ /app/
