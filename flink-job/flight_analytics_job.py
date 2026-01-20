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

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)

source = KafkaSource.builder() \
    .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS) \
    .set_topics("events_raw") \
    .set_group_id("flink-group") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

sink = KafkaSink.builder() \
    .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS) \
    .set_record_serializer(
        KafkaRecordSerializationSchema.builder()
        .set_topic("events_enriched")
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    ) \
    .build()

def enrich(value: str):
    event = json.loads(value)
    event["processed_by"] = "flink"
    return json.dumps(event)

stream = env.from_source(
    source,
    WatermarkStrategy.no_watermarks(),
    "Kafka Source"
)

stream.map(enrich).sink_to(sink)

env.execute("FastAPI → Flink → Kafka")
