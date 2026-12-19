FROM python:3.11-slim-bookworm

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && python -c "import duckdb; duckdb.connect().execute('INSTALL httpfs')"

COPY . .
