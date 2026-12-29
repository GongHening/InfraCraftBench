# Recipe of the node image and the SDK image of S2 (build targets "node" and "sdk"; the context is this
# directory). Each is a base image plus the Python 3.12 of the toolchain image, which bundle.sh copies
# together with the libraries it loads and which the wrapper python3 starts.
#   DONOR  the toolchain image, toolchain-abd627d7 in ../../release.json
#   NODE   the base of the node image, in which the node agent runs the participant's services
#   SDK    the base of the SDK image, in which the load clients and the ledger export run
# The published images s2-node-d932b48b and s2-sdk-142de332 carry the Python layer this recipe adds. A
# rebuild gets other image IDs; ../../execute and ../../acquire name the published ones.
ARG DONOR=docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
ARG NODE=infracraftbench-node:dev
ARG SDK=infracraftbench-sdk:local
FROM ${DONOR} AS python
COPY bundle.sh /tmp/s2-bundle.sh
RUN bash /tmp/s2-bundle.sh
FROM ${NODE} AS node
COPY --from=python /opt/s2-python /opt/s2-python
COPY python3 /usr/local/bin/python3
RUN ln -sfn /usr/local/bin/python3 /usr/bin/python3
FROM ${SDK} AS sdk
COPY --from=python /opt/s2-python /opt/s2-python
COPY python3 /usr/local/bin/python3
RUN ln -sfn /usr/local/bin/python3 /usr/bin/python3
