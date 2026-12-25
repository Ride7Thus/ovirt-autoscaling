# Development image; the packaged image (ubi9) comes with the RPM packaging
FROM python:3.12-slim AS build

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libxml2-dev \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt pyproject.toml README.md ./
COPY ovirt_autoscaling ./ovirt_autoscaling
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt . --no-deps


FROM python:3.12-slim

# libxml2 is used by the compiled part of the oVirt SDK
RUN apt-get update && apt-get install -y --no-install-recommends \
    libxml2 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir --no-index /wheels/*.whl && rm -rf /wheels

USER 1001
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD ["python3", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=4).status == 200 else 1)"]

CMD ["ovirt-autoscaling"]
