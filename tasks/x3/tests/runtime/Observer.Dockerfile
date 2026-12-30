FROM debian:13-slim
RUN apt-get update && apt-get install -y --no-install-recommends bpftrace=0.23.2-1 && rm -rf /var/lib/apt/lists/*
ENTRYPOINT ["bpftrace"]
