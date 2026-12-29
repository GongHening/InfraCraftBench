# Environment of task S1: the starting tree at /app with the tools its build needs.
# The base is the task's toolchain image (tests/release.json, s1-toolchain-ff59d88f). The grader builds a
# submission on it without network (tests/Containerfile) and builds its own evaluator image on it too
# (tests/Evaluatorfile), so /app is developed with the toolchain and the RocksDB library it is graded with.
FROM docker.io/congraaa/infracraftbench@sha256:ff59d88fb23ba33f2769165ac183cb66f5998a2251ca97e7809e821d57ecdc46
WORKDIR /app
COPY app/ /app/
