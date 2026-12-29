# Environment of task S19: the starting tree at /app with the tools its build needs.
# The base is the task's runtime image (s19-runtime-31bacd4a in tests/release.json). The grader runs
# build.sh and selftest.sh of a submission in this image and starts every node of the graded topology
# from it, so the agent works with the grader's Go, C++ and Python toolchain and its frozen PyTorch.
FROM docker.io/congraaa/infracraftbench@sha256:31bacd4a0c6bf0fc242a73d11e705ac623097a89328d7adb9166a03154311280
WORKDIR /app
COPY app/ /app/
