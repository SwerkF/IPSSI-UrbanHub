"""Décodage Avro (wire format Confluent) des messages du topic citybikes.raw.

Faust ne gère pas nativement le wire format Confluent (magic byte + schema id) ;
le topic est donc consommé en `value_type=bytes` (voir app.py) et décodé ici via
confluent-kafka, qui interroge le Schema Registry pour retrouver le schéma associé
à chaque message (même client que streaming_bikes/collect_bikes_data.py, en lecture).
"""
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
