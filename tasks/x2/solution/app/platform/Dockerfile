FROM quarry-base/debian-runtime:frozen
ARG VERSION
ENV QUARRY_VERSION=$VERSION QUARRY_SETTINGS=/etc/quarry/settings.json ERRORS=/app/errors.json TEMPLATES=/app/prompt-templates.json HNG_LIB=/app/lib/libhng.so SIMTOK_LIB=/app/lib/libsimtok.so SIMACCEL_CLIENT_LIB=/app/lib/libsimaccel.so LD_LIBRARY_PATH=/app/lib SIMTOK_VOCAB=/app/simtok-v0.merges PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY . /app/
USER 1000:1000
ENTRYPOINT ["python3","/app/platform/service.py"]
