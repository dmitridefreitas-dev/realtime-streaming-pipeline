FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

# -u keeps stdout unbuffered so logs stream in `docker compose logs`.
CMD ["python", "-u", "producer.py"]
