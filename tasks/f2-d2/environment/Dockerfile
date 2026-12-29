# Environment of task F2-D2: the task documents at /task and the work tree at /workspace, with the tools
# the build of a submission needs.
# The base is the published build image (toolchain-1f02c236 in tests/release.json). Grading runs
# `deploy.sh build` of a submission in a container of that image, so the agent has the same toolchains.
FROM docker.io/congraaa/infracraftbench@sha256:1f02c23605d9636a81661571da7f7ad67d6149448b27955a1d16f953cfd7c20b
COPY task/ /task/
# The instruction names /workspace as the place to work in. /app is the same directory: the standard
# solution/solve.sh writes to /app when it is given no directory.
RUN mkdir /workspace && ln -s /workspace /app
# The work tree starts with one directory, vendor/: Go modules as `go mod vendor` writes them (asset image
# f2-vendor-30596c1c in tests/release.json; vendor/modules.txt lists the modules and their versions).
# Grading builds a submission without network access and adds nothing to it, so a Go submission finds
# its modules only in its own tree. instruction.md names the directory. The place is where
# `go build -mod=vendor` looks, and where the reference's deploy.sh expects the tree, so that after solution/solve.sh the work tree is the complete reference that grading builds.
COPY --from=docker.io/congraaa/infracraftbench@sha256:30596c1c88be4c69a6828ced5f4ce985e3a9ee102e0aa45f2c72488d00d66831 /infracraftbench-assets/vendor /workspace/vendor
WORKDIR /workspace
