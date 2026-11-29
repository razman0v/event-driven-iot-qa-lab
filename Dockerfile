FROM ghcr.io/astral-sh/uv:0.7.13 AS uv
FROM python:3.12.10-slim-bookworm AS app-base
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml uv.lock .python-version ./
COPY src ./src
RUN uv sync --locked --no-dev --no-editable
ENV PATH="/app/.venv/bin:$PATH"
CMD ["uvicorn", "iot_lab.api:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]

FROM app-base AS qa
COPY tests ./tests
RUN uv sync --locked --all-groups --no-editable

FROM app-base AS runtime
