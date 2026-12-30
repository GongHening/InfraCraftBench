# Recipe of the S19 runtime image, published as s19-runtime-31bacd4a (images/catalog.toml): a base with
# the Go and C++ toolchains, CPython and PyTorch. runtime-assets.json describes the published build.
#
# The build context holds two directories that are not in the repository: the CPython tree as uv
# installs it (cpython-3.13.16-linux-x86_64-gnu) and a virtual environment made from it (venv) with
# the distributions listed in runtime-assets.json. BASE_IMAGE is the image recorded there as
# base_image. Use the local tag infracraftbench-s19-runtime:dev to try a new build.
ARG BASE_IMAGE
FROM ${BASE_IMAGE}
COPY cpython-3.13.16-linux-x86_64-gnu /opt/infracraftbench/cpython
COPY venv /opt/infracraftbench/torch-venv
RUN ln -sfn /opt/infracraftbench/cpython/bin/python3.13 /opt/infracraftbench/torch-venv/bin/python && sed -i 's|^home = .*|home = /opt/infracraftbench/cpython/bin|' /opt/infracraftbench/torch-venv/pyvenv.cfg
