FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1
ENV UV_LINK_MODE=copy

# Layer 1: install third-party dependencies (cached unless pyproject.toml/uv.lock change)
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --no-dev

# Layer 2: copy source and install the deeterflow package itself
COPY deeterflow/ ./deeterflow/
RUN uv sync --frozen --no-dev

ENTRYPOINT ["uv", "run", "deeterflow"]
CMD ["--help"]