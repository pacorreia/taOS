# Controller image for running taOS in Kubernetes (agents run as pods, see
# docs/deploy/kubernetes.md). Build from the repository root:
#   docker build -f deploy/k8s/Dockerfile -t <registry>/taos:<tag> .
FROM python:3.12-slim-bookworm

ARG KUBECTL_VERSION=v1.31.4
ARG TARGETARCH

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git tar \
    && curl -fsSLo /usr/local/bin/kubectl \
        "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH:-amd64}/kubectl" \
    && chmod +x /usr/local/bin/kubectl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/taos
COPY . /opt/taos
RUN pip install --no-cache-dir .

RUN useradd --create-home --uid 10001 taos \
    && mkdir -p /data /run/taos \
    && chown -R taos:taos /data /run/taos /opt/taos
USER taos

ENV TAOS_DATA_DIR=/data \
    TAOS_HOST=0.0.0.0 \
    TAOS_PORT=6969 \
    PYTHONUNBUFFERED=1

EXPOSE 6969
CMD ["python", "-m", "tinyagentos"]
