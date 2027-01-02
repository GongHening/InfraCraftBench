# Environment of task F1-D5: the starting tree at /app with the tools its build needs.
#
# CB_F1_D5_BUILD_IMAGE runs the offline build, deployment, storage services
# and SDK tests. The starting tree uses python3, go, tsc and node.
# The link relays use CB_F1_D5_NODE_IMAGE.
ARG ICB_BUILD=docker.io/congraaa/infracraftbench:toolchain-1f02c236

FROM ${ICB_BUILD}
WORKDIR /app
COPY app/ /app/
