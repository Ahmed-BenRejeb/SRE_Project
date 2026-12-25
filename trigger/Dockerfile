# trigger: Python 3.12 (same as trigger/.venv) + the locked dependencies from uv.lock.

FROM python:3.12-slim
RUN pip install --no-cache-dir uv==0.11.23
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
WORKDIR /app/trigger
# Dependencies first (cached layer), code second: editing trigger.py rebuilds in seconds.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --no-dev --no-cache
COPY *.py ./
# MPLCONFIGDIR: matplotlib wants a writable cache dir; the container runs as a uid with no home.
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 MPLCONFIGDIR=/tmp/mpl
EXPOSE 8092
# Exec form: python is PID 1 and gets SIGTERM, which trigger.py turns into a final checkpoint.
ENTRYPOINT ["python", "trigger.py"]
CMD ["--brokers", "redpanda:9092", "--addr", "0.0.0.0:8092"]
