FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy your FastAPI app file
COPY main.py ./main.py
COPY wait_for_kafka.py ./wait_for_kafka.py

ENV PYTHONUNBUFFERED=1

CMD ["sh", "-c", "python wait_for_kafka.py && uvicorn main:app --host 0.0.0.0 --port 8000"]
