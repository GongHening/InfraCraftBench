ARG BUILD_IMAGE
FROM ${BUILD_IMAGE}
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends openssh-server openssh-client strace tini && rm -rf /var/lib/apt/lists/*
COPY interpreter/ /opt/cpython/
COPY venv/ /opt/s20/
COPY wheels/ /opt/idd/wheels/
RUN rm /opt/s20/bin/python && ln -s /opt/cpython/bin/python3.13 /opt/s20/bin/python && sed -i 's|^home = .*|home = /opt/cpython/bin|' /opt/s20/pyvenv.cfg && useradd --create-home --uid 20000 wren && passwd -d wren && mkdir -p /run/sshd /opt/idd/train /opt/app /data /shared /run/wren /run/idd /run/observer && /opt/s20/bin/python3 -I -c 'import numpy, safetensors, torch; assert torch.distributed.is_gloo_available()'
