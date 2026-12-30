# Environment of task F2-D3: the task documents at /task and the work tree at /workspace, with the tools
# the build of a submission needs.
# The base is the published build image (build in the catalog). Grading runs
# `deploy.sh build` of a submission in a container of that image, so the agent has the same toolchains.
ARG ICB_BUILD=docker.io/congraaa/infracraftbench:toolchain-1f02c236
ARG ICB_F2_VENDOR=docker.io/congraaa/infracraftbench:f2-vendor-30596c1c

FROM ${ICB_F2_VENDOR} AS donor_f2_vendor
FROM ${ICB_BUILD}
COPY task/ /task/
# The instruction names /workspace as the place to work in. /app is the same directory: the standard
# solution/solve.sh writes to /app when it is given no directory.
RUN mkdir /workspace && ln -s /workspace /app
# The work tree starts with one directory, vendor/: Go modules as `go mod vendor` writes them (asset image
# f2-vendor-30596c1c in task.toml; vendor/modules.txt lists the modules and their versions).
# Grading builds a submission without network access and adds nothing to it, so a Go submission finds
# its modules only in its own tree. instruction.md names the directory. The place is where
# `go build -mod=vendor` looks, and where the reference's deploy.sh expects the tree, so that after solution/solve.sh the work tree is the complete reference that grading builds.
COPY --from=donor_f2_vendor /infracraftbench-assets/vendor /workspace/vendor
WORKDIR /workspace
