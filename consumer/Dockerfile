FROM python:3.10-slim

WORKDIR /app

COPY requirements.txt .

# Instalamos dependencias incluyendo prometheus_client
RUN pip install --no-cache-dir -r requirements.txt \
    && pip install --no-cache-dir prometheus_client

COPY consumer.py .

CMD ["python", "consumer.py"]
