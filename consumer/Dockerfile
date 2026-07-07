FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer.py .

# Prometheus metrics endpoint
EXPOSE 9100

CMD ["python", "-u", "consumer.py"]
