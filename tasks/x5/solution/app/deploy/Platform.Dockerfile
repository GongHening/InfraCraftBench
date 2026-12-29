ARG PLATFORM_BASE
FROM ${PLATFORM_BASE}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    SIMACCEL_LIB=/opt/infracraftbench/lib/libsimaccel.so SIMTOK_LIB=/opt/infracraftbench/lib/libsimtok.so
WORKDIR /app
COPY *.py /app/
RUN chmod 0555 /app && chmod 0444 /app/*.py
USER 10001:10001
RUN python3 -c "import main,simaccel,simtok; simaccel.load(); simtok.load('/opt/infracraftbench/share/simtok-v0.merges').close()"
ENTRYPOINT ["python3", "/app/main.py"]
