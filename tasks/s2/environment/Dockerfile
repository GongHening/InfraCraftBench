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
# tar command of shared/grader/launch and checks the three files against their digests, the first three
# lines of tests/native-runtime-inputs.sha256. Nothing else of the assets reaches the environment image.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340 AS assets
COPY --from=docker.io/congraaa/infracraftbench@sha256:655f641f54514afb8bf92976a6b766bd3f364bfdcbefd983c95cdecd926642d4 \
     /infracraftbench-assets/assets.tar.gz /tmp/assets.tar.gz
RUN mkdir /assets \
 && tar --extract --gzip --file /tmp/assets.tar.gz --directory /assets --no-same-owner \
 && cd /assets \
 && { echo "62b6e974412aba5dd08cd8000d59ed4c7712fc1c6dbef4cd4b8cc64073cd22bd  resume-pilot-v2/runtime/shared/lib/libsimaccel.so"; \
      echo "3b5895a82e6b084a1e38df8255405f834024118969674334e9912f7b8a4e9e5d  resume-pilot-v2/runtime/shared/lib/libsimtok.so"; \
      echo "0824da34472789feadd744dae2347a151ab460135c7ca3082e57243f0b12146c  resume-pilot-v2/runtime/shared/share/simtok-v0.merges"; \
    } | sha256sum --check --strict -

FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
COPY --from=assets /assets/resume-pilot-v2/runtime/shared/ /opt/infracraftbench/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib
WORKDIR /app
COPY app/ /app/
