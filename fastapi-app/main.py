import os
import json
from typing import Optional
from fastapi import FastAPI
from pydantic import BaseModel, Field
from confluent_kafka import Producer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

producer_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
}
producer = Producer(producer_conf)

app = FastAPI(title="Flight Events API")


def _delivery_report(err, msg):
    if err is not None:
        # Log or handle error in real app
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}] offset {msg.offset()}")


class FlightEvent(BaseModel):
    flight_id: str
    airline_code: str
    origin: str
    destination: str
    event_type: str = Field(description="SCHEDULED|DEPARTED|ARRIVED|CANCELLED")
    event_time: str = Field(description="ISO-8601 timestamp")


class FlightDelay(BaseModel):
    flight_id: str
    delay_minutes: int
    reason: Optional[str] = None
    reported_time: str


class Airport(BaseModel):
    airport_code: str
    city: str
    country: str
    timezone: str


class Airline(BaseModel):
    airline_code: str
    airline_name: str
    alliance: Optional[str] = None


def send_to_kafka(topic: str, value: dict):
    payload = json.dumps(value).encode("utf-8")
    producer.produce(topic, value=payload, callback=_delivery_report)
    producer.poll(0)


@app.post("/events/flight")
async def publish_flight_event(event: FlightEvent):
    send_to_kafka("flight_events", event.model_dump())
    return {"status": "ok"}


@app.post("/events/delay")
async def publish_flight_delay(event: FlightDelay):
    send_to_kafka("flight_delays", event.model_dump())
    return {"status": "ok"}


@app.post("/events/airport")
async def publish_airport(airport: Airport):
    send_to_kafka("airports", airport.model_dump())
    return {"status": "ok"}


@app.post("/events/airline")
async def publish_airline(airline: Airline):
    send_to_kafka("airlines", airline.model_dump())
    return {"status": "ok"}


@app.get("/health")
async def health():
    return {"status": "up"}
