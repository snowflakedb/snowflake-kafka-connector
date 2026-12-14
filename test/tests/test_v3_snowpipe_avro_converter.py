"""RECORD_CONTENT written by V3SnowpipeAvroConverter keeps the KC v3 Snowpipe shape.

KC v3's SnowflakeAvroConverter stored each Schema Registry Avro record as its
Avro JSON rendering: unions unwrapped, date/time/timestamp values as raw
numbers, bytes as an ISO-8859-1 string, fixed as signed bytes, decimals as
numbers (exact integers when the scale is 0), and non-finite doubles as
strings. It also stored the writer schema id in RECORD_METADATA:schema_id.
A null value (a tombstone) was stored as {} with schema_id 0.

v3 can't run on the Confluent platform here (its bundled Schema Registry
classes clash with the platform's: "CelExecutor not a subtype of
RuleExecutor"), so the expected document is the one KC v3.5.7 produces for
this record, checked against the real v3 converter in unit tests. v4-only.
"""

import decimal
import json

import pytest
from confluent_kafka import avro

from lib.config_migration import V4_CONFIG_TEMPLATE
from lib.fixtures.table import Table

VALUE_SCHEMA = avro.loads("""
{
    "type": "record",
    "name": "Event",
    "namespace": "kc3compat",
    "fields": [
        {"name": "id", "type": "string"},
        {"name": "v", "type": ["null", "string", "int"]},
        {"name": "cust", "type": {"type": "record", "name": "Customer", "fields": [
            {"name": "email", "type": ["null", "string", "int"]}]}},
        {"name": "tags", "type": {"type": "array", "items": ["null", "string", "int"]}},
        {"name": "d", "type": {"type": "int", "logicalType": "date"}},
        {"name": "tm", "type": {"type": "int", "logicalType": "time-millis"}},
        {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "b", "type": "bytes"},
        {"name": "f", "type": {"type": "fixed", "name": "F4", "size": 4}},
        {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal",
            "precision": 10, "scale": 2}},
        {"name": "big", "type": {"type": "bytes", "logicalType": "decimal",
            "precision": 38, "scale": 0}},
        {"name": "ratio", "type": "double"}
    ]
}
""")

VALUE = {
    "id": "a",
    "v": "m",
    "cust": {"email": "a@b.c"},
    "tags": ["x", 5, None],
    "d": 19737,
    "tm": 37800000,
    "ts": 1705312800000,
    "b": b"hi\xff",
    "f": b"\x01\xff\x00\x7f",
    "amt": decimal.Decimal("12345.67"),
    "big": decimal.Decimal("12345678901234567890123456789012345678"),
    "ratio": float("inf"),
}

KC3_RECORD_CONTENT = {
    "id": "a",
    "v": "m",
    "cust": {"email": "a@b.c"},
    "tags": ["x", 5, None],
    "d": 19737,
    "tm": 37800000,
    "ts": 1705312800000,
    "b": "hi\u00ff",
    "f": [1, -1, 0, 127],
    "amt": 12345.67,
    "big": 12345678901234567890123456789012345678,
    "ratio": "Infinity",
}


@pytest.mark.confluent_only
@pytest.mark.parametrize("connector_version", ["v4"], indirect=True)
def test_v3_snowpipe_avro_converter(
    driver,
    connector_version,
    create_connector,
    create_topics,
    wait_for_rows,
):
    # Uppercase so the auto-created table name matches the topic.
    topic = create_topics(["V3_SNOWPIPE_AVRO"], with_tables=False)[0]
    connector = create_connector(
        v4_config={
            **V4_CONFIG_TEMPLATE,
            "topics": topic,
            "key.converter": "org.apache.kafka.connect.storage.StringConverter",
            "value.converter": "com.snowflake.kafka.connector.records.V3SnowpipeAvroConverter",
            "value.converter.schema.registry.url": "CONFLUENT_SCHEMA_REGISTRY",
            "snowflake.enable.schematization": "false",
        }
    )
    driver.startConnectorWaitTime()

    driver.sendAvroSRData(topic, [VALUE], VALUE_SCHEMA)
    driver.sendBytesData(topic, [None])

    table = Table(driver, topic)
    wait_for_rows(table.name, 2, connector_name=connector.name)

    row, tombstone = table.select(
        "RECORD_CONTENT, RECORD_METADATA, "
        "RECORD_CONTENT:v::string AS V, "
        "RECORD_CONTENT:cust:email::string AS EMAIL, "
        "TO_TIMESTAMP_NTZ(RECORD_CONTENT:ts::NUMBER, 3)::string AS TS, "
        "RECORD_CONTENT:big::string AS BIG, "
        "TYPEOF(RECORD_CONTENT:big) AS BIG_TYPE, "
        "TYPEOF(RECORD_CONTENT:amt) AS AMT_TYPE, "
        "TYPEOF(RECORD_CONTENT:ratio) AS RATIO_TYPE",
        "ORDER BY RECORD_METADATA:offset::NUMBER",
    )

    content = json.loads(row["RECORD_CONTENT"])
    assert content == KC3_RECORD_CONTENT, row["RECORD_CONTENT"]

    # KC v3-era queries over RECORD_CONTENT keep working.
    assert row["V"] == "m"
    assert row["EMAIL"] == "a@b.c"
    assert row["TS"] == "2024-01-15 10:00:00.000"
    assert row["BIG"] == "12345678901234567890123456789012345678"
    assert row["BIG_TYPE"] == "INTEGER"
    assert row["AMT_TYPE"] == "DECIMAL"
    assert row["RATIO_TYPE"] == "VARCHAR"

    metadata = json.loads(row["RECORD_METADATA"])
    assert isinstance(metadata.get("schema_id"), int), row["RECORD_METADATA"]
    assert metadata["schema_id"] > 0, row["RECORD_METADATA"]

    # KC v3-era tombstone detection keeps working.
    assert json.loads(tombstone["RECORD_CONTENT"]) == {}, tombstone["RECORD_CONTENT"]
    tombstone_metadata = json.loads(tombstone["RECORD_METADATA"])
    assert tombstone_metadata.get("schema_id") == 0, tombstone["RECORD_METADATA"]
