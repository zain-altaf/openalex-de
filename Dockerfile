FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/

WORKDIR /app

# add the virtual environment to the PATH
ENV PATH="/app/.venv/bin:$PATH"

# Copy dependency files
COPY pyproject.toml uv.lock .python-version ./

# ensure that the locked deps from the uv.lock are used
RUN uv sync --locked --no-dev


# Copy application code
COPY main.py main.py
COPY constants.py constants.py
COPY utils.py utils.py

COPY 2026-03-30-part-0000-short.csv /app/

ENTRYPOINT ["python", "main.py"]