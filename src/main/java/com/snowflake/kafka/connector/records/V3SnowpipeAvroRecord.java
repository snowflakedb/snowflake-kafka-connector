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
  private final boolean nullValue;

  V3SnowpipeAvroRecord(int schemaId) {
    this(schemaId, false);
  }

  private V3SnowpipeAvroRecord(int schemaId, boolean nullValue) {
    this.schemaId = schemaId;
    this.nullValue = nullValue;
  }

  /**
   * The record Kafka Connector v3 wrote for a null value payload: an empty document with schema id
   * 0 that is still a null value.
   */
  static V3SnowpipeAvroRecord nullValue() {
    return new V3SnowpipeAvroRecord(0, true);
  }

  int schemaId() {
    return schemaId;
  }

  /** True only for an unchanged {@link #nullValue()} record. */
  boolean isNullValue() {
    return nullValue && isEmpty();
  }
}
