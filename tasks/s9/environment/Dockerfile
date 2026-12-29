# Environment of task S9: the starting tree at /app with the tools its build needs.
# The base is the published toolchain image "toolchain-1f02c236" of tests/release.json. The grader builds a
# submission in this image without network and runs every Bramble role, the loader probes and its own
# evaluator programs in it, so the agent works with the compilers and the interpreter that grading uses.
FROM docker.io/congraaa/infracraftbench@sha256:1f02c23605d9636a81661571da7f7ad67d6149448b27955a1d16f953cfd7c20b
WORKDIR /app
COPY app/ /app/
