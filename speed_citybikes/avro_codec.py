"""Décodage Avro (wire format Confluent) des messages citybikes.raw."""
from __future__ import annotations

from typing import Any, Dict

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .config import KAFKA_TOPIC_RAW, SCHEMA_REGISTRY_URL

_schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
_avro_deserializer = AvroDeserializer(_schema_registry_client)
_value_context = SerializationContext(KAFKA_TOPIC_RAW, MessageField.VALUE)


def decode_station(raw_value: bytes) -> Dict[str, Any]:
    return _avro_deserializer(raw_value, _value_context)
