# Environment of task S20: the starting tree at /app with the tools its build needs.
# The base is the task's runtime image (s20-runtime-99394c83 in tests/release.json). In grading a
# submission is built in it with "bash build.sh", without network, and the nine nodes of every case, the
# deployment container and the evaluator are started from it. It holds the Rust and Go toolchains that
# build.sh calls, the frozen interpreter /opt/s20/bin/python3 with torch, numpy and safetensors, an SSH
# server and strace.
FROM docker.io/congraaa/infracraftbench@sha256:99394c83a8c4f2d0c850198ca93c534f9a5d715d00ca0950da80fd7549b702da
WORKDIR /app
COPY app/ /app/
