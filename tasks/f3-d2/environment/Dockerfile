# Environment of task F3-D2: the starting tree at /app with the tools its build needs.
# The base is the published F3 runtime image (f3-d2-runtime-1c125780 in tests/release.json). Grading
# builds and runs a submission in containers of this image (the builder and platform roles), so the
# agent has what a submission finds there: the system python3, the frozen interpreter at
# /opt/infracraftbench/torch-venv, corpus-v1 at /datasets/corpus-v1 and the lock at /opt/idd/runtime-lock.json.
FROM docker.io/congraaa/infracraftbench@sha256:1c125780cb7c7b5dbd2f366379c588c27f57a4e6ef7f93e841f8788a8f5ff522
WORKDIR /app
COPY app/ /app/
