package com.snowflake.kafka.connector.records;

import java.util.LinkedHashMap;

/**
 * A record from {@link V3SnowpipeAvroConverter}: the Kafka Connector v3 {@code RECORD_CONTENT}
 * document, plus the Schema Registry id of the schema it was written with. Kafka Connector v3
 * stored that id in {@code RECORD_METADATA} as {@code schema_id}, or {@code key_schema_id} for a
 * key.
 */
final class V3SnowpipeAvroRecord extends LinkedHashMap<String, Object> {

  private final int schemaId;

  V3SnowpipeAvroRecord(int schemaId) {
    this.schemaId = schemaId;
  }

  int schemaId() {
    return schemaId;
  }
}
