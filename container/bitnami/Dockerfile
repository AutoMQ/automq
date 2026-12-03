# Copyright Broadcom, Inc. All Rights Reserved.
# SPDX-License-Identifier: APACHE-2.0

FROM docker.io/bitnami/minideb:bookworm AS extractor

COPY automq-*.tgz /tmp/
RUN mkdir -p /output && \
    tar -zxf /tmp/automq-*.tgz -C /output --strip-components=1

FROM docker.io/bitnami/minideb:bookworm

ARG JAVA_EXTRA_SECURITY_DIR="/bitnami/java/extra-security"
ARG TARGETARCH

LABEL org.opencontainers.image.base.name="docker.io/bitnami/minideb:bookworm" \
      org.opencontainers.image.created="2025-04-27T21:51:40Z" \
      org.opencontainers.image.description="AutoMQ packaged by AutoMQ, Inc." \
      org.opencontainers.image.ref.name="3.9.0-debian-12-r13" \
      org.opencontainers.image.source="https://github.com/AutoMQ/automq/tree/main/container" \
      org.opencontainers.image.title="automq" \
      org.opencontainers.image.vendor="AutoMQ, Inc." \
      org.opencontainers.image.version="3.9.0"

ENV HOME="/" \
    OS_ARCH="${TARGETARCH:-amd64}" \
    OS_FLAVOUR="debian-12" \
    OS_NAME="linux"

COPY prebuildfs /
SHELL ["/bin/bash", "-o", "errexit", "-o", "nounset", "-o", "pipefail", "-c"]
# Install required system packages and dependencies
RUN apt-get update && apt-get install -y ca-certificates curl procps zlib1g libjemalloc-dev && \
    apt-get clean && rm -rf /var/lib/apt/lists /var/cache/apt/archives
# Temurin 21.0.13.1+2 includes the fix for CVE-2026-114938.
RUN case "${OS_ARCH}" in \
      amd64) temurin_arch=x64; sha256=18f44fab9065217f3ba61d0eef8a7b5f3c3713aa7293001b0d4ac10ede3850f0 ;; \
      arm64) temurin_arch=aarch64; sha256=52bc58323d9266538a6361a3cf8365fc1186dd9510d7f33f623681c4aabb7e72 ;; \
      *) echo "Unsupported architecture: ${OS_ARCH}" >&2; exit 1 ;; \
    esac && \
    curl -fsSL "https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jre_${temurin_arch}_linux_hotspot_21.0.13.1_2.tar.gz" \
      -o /tmp/temurin-jre.tar.gz && \
    printf '%s  %s\n' "${sha256}" /tmp/temurin-jre.tar.gz | sha256sum -c - && \
    mkdir -p /opt/bitnami/java && \
    tar -zxf /tmp/temurin-jre.tar.gz -C /opt/bitnami/java --strip-components=1 --no-same-owner && \
    rm /tmp/temurin-jre.tar.gz
COPY --from=extractor --chown=1001:0 /output /opt/bitnami/kafka
RUN chmod g+rwX /opt/bitnami
RUN find / -perm /6000 -type f -exec chmod a-s {} \; || true
RUN ln -s /opt/bitnami/scripts/kafka/entrypoint.sh /entrypoint.sh
RUN ln -s /opt/bitnami/scripts/kafka/run.sh /run.sh

COPY rootfs /
RUN find /opt/bitnami/scripts -type f -exec chmod g+rwX {} \; && \
    find /opt/bitnami/scripts -type f -exec chmod +x {} \;
RUN /opt/bitnami/scripts/java/postunpack.sh
RUN /opt/bitnami/scripts/kafka/postunpack.sh
ENV APP_VERSION="3.9.0" \
    BITNAMI_APP_NAME="kafka" \
    JAVA_HOME="/opt/bitnami/java" \
    PATH="/opt/bitnami/common/bin:/opt/bitnami/java/bin:/opt/bitnami/kafka/bin:$PATH"

EXPOSE 9092

RUN arch=$(uname -m) \
    && target_file="/usr/lib/${arch}-linux-gnu/libjemalloc.so" \
    && { test -f "$target_file" || { echo "Error: $target_file not found"; exit 1; }; } \
    && ln -sv "$target_file" /usr/lib/libjemalloc.so
ENV LD_PRELOAD="/usr/lib/libjemalloc.so"

USER 1001
ENTRYPOINT [ "/opt/bitnami/scripts/kafka/entrypoint.sh" ]
CMD [ "/opt/bitnami/scripts/kafka/run.sh" ]
