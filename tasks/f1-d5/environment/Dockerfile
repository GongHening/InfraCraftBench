# Environment of task F1-D5: the starting tree at /app with the tools its build needs.
#
# The base is the image in which the grader builds a submission offline (./deploy.sh build) and runs its
# deploy.sh and its SDK test programs: CB_F1_D5_BUILD_IMAGE in tests/release.json. The build of the
# starting tree calls python3, go and tsc, and its TypeScript SDK test program runs on node. The services
# of a submission run in another image, the node image (CB_F1_D5_NODE_IMAGE in tests/release.json).
FROM docker.io/congraaa/infracraftbench@sha256:1f02c23605d9636a81661571da7f7ad67d6149448b27955a1d16f953cfd7c20b
WORKDIR /app
COPY app/ /app/
