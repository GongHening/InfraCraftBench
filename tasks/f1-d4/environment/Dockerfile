# Environment of task F1-D4: the task documents at /task and an empty work tree at /workspace, with the
# tools the build of a submission needs.
# The base is the published build and node image (f1-d4-image-0fe2f683 in tests/release.json,
# CB_F1_D4_IMAGE in grading). Grading runs `deploy.sh build` of a submission in a container of that
# image and starts the five nodes and the deployer from it, so the agent has the toolchain and the
# runtime its submission is graded with.
FROM docker.io/congraaa/infracraftbench@sha256:0fe2f683065eb8a645b7a90cf97ce912bfb689b3bfbc17663e2923baee36814e
COPY task/ /task/
# The instruction names /workspace as the place to work in. /app is the same directory: the standard
# solution/solve.sh writes to /app when it is given no directory.
RUN mkdir /workspace && ln -s /workspace /app
WORKDIR /workspace
