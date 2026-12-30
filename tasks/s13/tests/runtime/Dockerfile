ARG BASE_IMAGE
FROM ${BASE_IMAGE}
COPY simaccel /opt/s13/simaccel
COPY bootstrap.sh /opt/s13/bootstrap.sh
RUN bash /opt/s13/bootstrap.sh
RUN mkdir -m 0700 /trust
ENV PATH="/opt/s13/venv/bin:/opt/s13/go/bin:/root/.cargo/bin:${PATH}"     LD_LIBRARY_PATH="/opt/s13/lib"     INFRACRAFTBENCH_LIB_DIR="/opt/s13/lib"     HALYARD_SIMTOK_MERGES="/opt/s13/simaccel/simtok/vocab/simtok-v0.merges"     PYTHONDONTWRITEBYTECODE="1"
