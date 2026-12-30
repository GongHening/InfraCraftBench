# Environment of task S2: the starting tree at /app with the tools its build needs.
#
# The base is the toolchain image (toolchain in the catalog), in which the grader builds a
# submission offline with `deploy.sh build`. That build also reads the SimAccel client and tokenizer
# libraries and the vocabulary under /opt/infracraftbench (app/build.sh names the three files). In grading
# they come from the asset image (s2-assets in the catalog): the grader mounts the
# directory resume-pilot-v2/runtime/shared of the unpacked assets at /opt/infracraftbench in the containers
# that build a submission, run its SDK test programs or run its services, and sets LD_LIBRARY_PATH there.
# The same directory is copied here.
#
# The asset image holds one archive, /infracraftbench-assets/assets.tar.gz. The first stage unpacks it with the
# tar command of src/infracraftbench/runner/resources.py. Only the shared runtime enters the final image.
ARG ICB_TOOLCHAIN=docker.io/congraaa/infracraftbench:toolchain-abd627d7
ARG ICB_S2_ASSETS=docker.io/congraaa/infracraftbench:s2-assets-v1-20261204-655f641f

FROM ${ICB_S2_ASSETS} AS donor_s2_assets
FROM ${ICB_TOOLCHAIN} AS assets
COPY --from=donor_s2_assets \
     /infracraftbench-assets/assets.tar.gz /tmp/assets.tar.gz
RUN mkdir /assets \
 && tar --extract --gzip --file /tmp/assets.tar.gz --directory /assets --no-same-owner

FROM ${ICB_TOOLCHAIN}
COPY --from=assets /assets/resume-pilot-v2/runtime/shared/ /opt/infracraftbench/
ENV LD_LIBRARY_PATH=/opt/infracraftbench/lib
WORKDIR /app
COPY app/ /app/
