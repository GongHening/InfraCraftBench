# Environment of task F3-D2: the starting tree at /app with the tools its build needs.
# The base is the published F3 runtime image (f3-runtime in the catalog). Grading
# builds and runs a submission in containers of this image (the builder and platform roles), so the
# agent has what a submission finds there: the system python3, the frozen interpreter at
# /opt/infracraftbench/torch-venv, corpus-v1 at /datasets/corpus-v1 and the lock at /opt/idd/runtime-lock.json.
ARG ICB_F3_RUNTIME=docker.io/congraaa/infracraftbench:f3-d2-runtime-1c125780

FROM ${ICB_F3_RUNTIME}
WORKDIR /app
COPY app/ /app/
