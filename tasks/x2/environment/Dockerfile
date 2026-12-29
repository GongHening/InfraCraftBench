# Environment of task X2: the starting tree at /app with the tools its build needs.
#
# The base is the toolchain image in which the grader builds a submission offline (tests/build runs
# build.sh --target sdk and --target context there), runs its selftest.sh and deploy.sh and runs the
# collector: "toolchain-abd627d7" in tests/release.json. The grader's build container puts TypeScript
# 5.6.3 first in PATH, unpacked from the npm package whose digest tests/build pins; the same package
# is unpacked here in the same way, so that tsc is the compiler the grader uses.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
ADD https://registry.npmjs.org/typescript/-/typescript-5.6.3.tgz /tmp/typescript-5.6.3.tgz
RUN echo "ef67f8d8ad895858024b7339d3e34bf112cae3c5db1f538c3079038b17ae30fa  /tmp/typescript-5.6.3.tgz" | sha256sum --check \
 && mkdir /opt/typescript \
 && tar xzf /tmp/typescript-5.6.3.tgz --strip-components=1 --no-same-owner -C /opt/typescript \
 && rm /tmp/typescript-5.6.3.tgz
ENV PATH=/opt/typescript/bin:$PATH
WORKDIR /app
COPY app/ /app/
