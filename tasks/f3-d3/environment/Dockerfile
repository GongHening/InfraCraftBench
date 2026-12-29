# Environment of task F3-D3: the starting tree at /app with the tools its build needs.
#
# The base is the published toolchain image (toolchain-abd627d7 in tests/release.json, CB_F3_D3_IMAGE in
# grading). Grading builds a submission in a container of this image and starts the controller and the
# four workers from it. Into those containers it binds three things of the asset image
# (f3-d3-assets-v3.1-20261203-c9c20a34 in tests/release.json) at the paths the task's contract and workload name:
# the frozen interpreter, corpus-v1 and the runtime lock. The same files are copied here. Grading also
# binds its own copy of the workload at /opt/idd/train; here the workload is /app/codebase/workload.
#
# One thing differs in grading: /usr is not the image's own there. Grading binds the /usr of the
# environment the evaluator runs in, so the system tools a submission finds at grading (python3, the
# compilers) are that environment's and not this image's.
FROM docker.io/congraaa/infracraftbench@sha256:abd627d722bb634367fedd8967dc5621675d9ffa9fec4b1edfd05fc126f97340
COPY --from=docker.io/congraaa/infracraftbench@sha256:c9c20a344a9741424bbd56b1bf8510553dc3a7cfd8d86a6c7978db421162048f \
     /infracraftbench-assets/runtime/venv/ /opt/infracraftbench/torch-venv/
COPY --from=docker.io/congraaa/infracraftbench@sha256:c9c20a344a9741424bbd56b1bf8510553dc3a7cfd8d86a6c7978db421162048f \
     /infracraftbench-assets/corpus-v1/ /datasets/corpus-v1/
COPY --from=docker.io/congraaa/infracraftbench@sha256:c9c20a344a9741424bbd56b1bf8510553dc3a7cfd8d86a6c7978db421162048f \
     /infracraftbench-assets/runtime/runtime-lock.json /opt/idd/runtime-lock.json
WORKDIR /app
COPY app/ /app/
