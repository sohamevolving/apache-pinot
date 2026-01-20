import os
import json
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
)
from pyflink.common.watermark_strategy import WatermarkStrategy

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)

source = KafkaSource.builder() \
    .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS) \
    .set_topics(
        "flight_events",
        "flight_delays",
        "airports",
        "airlines",
    ) \
    .set_group_id("flink-flight-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

sink = KafkaSink.builder() \
    .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS) \
    .set_record_serializer(
        KafkaRecordSerializationSchema.builder()
        .set_topic("events_enriched")  # single enriched topic
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    ) \
    .build()

def enrich(value: str) -> str:
    event = json.loads(value)
    event["processed_by"] = "flink"
    return json.dumps(event)

stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Flight Events Source"
)

stream.map(enrich).sink_to(sink)

env.execute("Flight Events Flink Job")

