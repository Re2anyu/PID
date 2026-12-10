FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY tests/data /data
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
RUN useradd -m app && chown -R app /app
USER app
