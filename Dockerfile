FROM docker.io/library/alpine:edge AS build
RUN apk add --no-cache python3
WORKDIR /src
COPY pyproject.toml README.md ./
COPY src ./src
RUN python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/venv/bin/pip install --no-cache-dir . \
 && find /opt/venv -name __pycache__ -prune -exec rm -rf {} +

FROM docker.io/library/alpine:edge
LABEL org.opencontainers.image.source="https://github.com/itamarjp/isavail-br-mcp" \
      org.opencontainers.image.description="MCP server: disponibilidade de domínios .br (ISAVAIL)" \
      org.opencontainers.image.licenses="BSD-2-Clause"
RUN apk add --no-cache python3 \
 && install -d -o 65534 -g 65534 /data
COPY --from=build /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PORT=8000 \
    ISAVAIL_DB=/data/isavail-cache.sqlite
VOLUME /data
USER 65534:65534
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO- "http://127.0.0.1:${PORT}/healthz" >/dev/null || exit 1
ENTRYPOINT ["isavail-br-mcp"]
