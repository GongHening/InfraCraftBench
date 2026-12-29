# Environment of task S2: the starting tree at /app with the tools its build needs.
#
# The base is the toolchain image (toolchain-abd627d7 in tests/release.json), in which the grader builds a
# submission offline with `deploy.sh build`. That build also reads the SimAccel client and tokenizer
# libraries and the vocabulary under /opt/infracraftbench (app/build.sh names the three files). In grading
# they come from the asset image (s2-assets-v1-20261204-655f641f in tests/release.json): the grader mounts the
# directory resume-pilot-v2/runtime/shared of the unpacked assets at /opt/infracraftbench in the containers
# that build a submission, run its SDK test programs or run its services, and sets LD_LIBRARY_PATH there.
# The same directory is copied here.
#
# The asset image holds one archive, /infracraftbench-assets/assets.tar.gz. The first stage unpacks it with the
# tar command of shared/grader/launch. Only the shared runtime enters the final image.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340 AS assets
COPY --from=docker.io/congraaa/infracraftbench@sha256:655f641f54514afb8bf92976a6b766bd3f364bfdcbefd983c95cdecd926642d4 \
     /infracraftbench-assets/assets.tar.gz /tmp/assets.tar.gz
RUN mkdir /assets \
 && tar --extract --gzip --file /tmp/assets.tar.gz --directory /assets --no-same-owner

FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
COPY --from=assets /assets/resume-pilot-v2/runtime/shared/ /opt/infracraftbench/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib
WORKDIR /app
COPY app/ /app/
