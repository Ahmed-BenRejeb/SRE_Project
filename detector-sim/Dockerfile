# detector-sim: Python 3.13 (same as detector-sim/.venv). The 2.2 GB ROOT file is NOT in the
# image: mount it at /app/data (compose does). Code and data change independently.

FROM python:3.13-slim
RUN pip install --no-cache-dir uv==0.11.23
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
WORKDIR /app/detector-sim
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --no-dev --no-cache
COPY sim.py ./
ENV PATH=/opt/venv/bin:$PATH
ENTRYPOINT ["python", "sim.py"]
