import socket
import time
import os

host = os.getenv("KAFKA_HOST", "kafka")
port = int(os.getenv("KAFKA_PORT", "9092"))

print(f"Waiting for Kafka at {host}:{port}...")

while True:
    try:
        with socket.create_connection((host, port), timeout=5):
            print("Kafka is up!")
            break
    except Exception:
        print("Kafka not ready, retrying in 5s...")
        time.sleep(5)
