package com.snowflake.kafka.connector.records;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.storage.Converter;

/**
 * A sink-only {@code value.converter} for Confluent Schema Registry Avro that produces the record
 * value in the JSON shape the Kafka Connector v3 {@code SnowflakeAvroConverter} wrote to {@code
 * RECORD_CONTENT} in Snowpipe mode. Only Avro records are accepted. Records are returned without a
 * Connect schema, so they are stored as a single {@code RECORD_CONTENT} document and require {@code
 * snowflake.enable.schematization=false}. As in Kafka Connector v3, the writer schema id is stored
 * in {@code RECORD_METADATA} as {@code schema_id}, or {@code key_schema_id} when used as the {@code
 * key.converter}.
 *
 * <p>Supports the optional {@value #READER_SCHEMA_CONFIG} property: an Avro schema that every
 * record is resolved to (projection, defaults, aliases, and type promotion) before conversion. The
 * reader schema carries no Data Contracts rules, so with it set the writer schema's rules, such as
 * field encryption, don't run. Schema Registry connection, authentication, and TLS settings are the
 * standard Confluent deserializer properties.
 *
 * <p>Every record that can't be converted, including one that fails because Schema Registry is
 * unreachable or rejects the credentials, throws {@link DataException}. Kafka Connect then fails
 * the task or, with {@code errors.tolerance=all}, skips the record or sends it to the dead letter
 * queue, without applying {@code errors.retry.timeout}.
 */
public final class V3SnowpipeAvroConverter implements Converter, Closeable {

  /** Optional Avro reader schema, as JSON, applied to every record. */
  public static final String READER_SCHEMA_CONFIG = "reader.schema";

  private final SchemaRegistryClient registryOverride;
  private KafkaAvroDeserializer deserializer;
  private Schema readerSchema;

  /** Creates a converter that builds its Schema Registry client from its configuration. */
  public V3SnowpipeAvroConverter() {
    this(null);
  }

  /** Creates a converter that reads schemas from {@code registry}. */
  V3SnowpipeAvroConverter(SchemaRegistryClient registry) {
    this.registryOverride = registry;
  }

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    this.readerSchema = parseReaderSchema(configs.get(READER_SCHEMA_CONFIG));
    Map<String, Object> deserializerConfigs = withDefaults(configs);
    deserializerConfigs.remove(READER_SCHEMA_CONFIG);
    // The value mapper reproduces the KC v3 rendering from generic records whose date, time,
    // timestamp, and decimal values are still raw Avro values, read with the writer schema or
    // reader.schema. Specific or reflect records, converted logical values, or reading with the
    // latest registered schema would change that rendering, so these settings can't be turned on.
    requireFalse(deserializerConfigs, KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG);
    requireFalse(
        deserializerConfigs, KafkaAvroDeserializerConfig.AVRO_USE_LOGICAL_TYPE_CONVERTERS_CONFIG);
    requireFalse(deserializerConfigs, AbstractKafkaSchemaSerDeConfig.SCHEMA_REFLECTION_CONFIG);
    requireFalse(deserializerConfigs, AbstractKafkaSchemaSerDeConfig.USE_LATEST_VERSION);
    Object latestWithMetadata =
        deserializerConfigs.get(AbstractKafkaSchemaSerDeConfig.USE_LATEST_WITH_METADATA);
    if (latestWithMetadata != null && !latestWithMetadata.toString().trim().isEmpty()) {
      throw new ConfigException(
          AbstractKafkaSchemaSerDeConfig.USE_LATEST_WITH_METADATA,
          latestWithMetadata,
          "must not be set for this converter");
    }
    KafkaAvroDeserializer configured =
        registryOverride == null
            ? new KafkaAvroDeserializer()
            : new KafkaAvroDeserializer(registryOverride);
    configured.configure(deserializerConfigs, isKey);
    close();
    this.deserializer = configured;
  }

  /**
   * Returns a copy of {@code configs} with this converter's defaults applied. User-set values win.
   *
   * <p>Disables Confluent's ServiceLoader discovery of Data Contracts rule executors ({@code
   * rule.service.loader.enable}). On Confluent Platform workers the rule executor implementations
   * on the worker's base classpath are loaded by a different classloader than the Confluent classes
   * bundled with this connector, and configuration fails with "not a subtype".
   */
  static Map<String, Object> withDefaults(Map<String, ?> configs) {
    Map<String, Object> withDefaults = new HashMap<>(configs);
    withDefaults.putIfAbsent(AbstractKafkaSchemaSerDeConfig.RULE_SERVICE_LOADER_ENABLE, false);
    return withDefaults;
  }

  /**
   * Converts a Confluent-framed Avro record. A null payload is a tombstone. Malformed payloads,
   * unknown schema ids, Schema Registry failures, data that isn't an Avro record, records that
   * can't be resolved to the reader schema, values that can't be mapped, and values nested more
   * than {@value V3SnowpipeAvroValueMapper#MAX_DEPTH} records, arrays, or maps deep throw {@link
   * DataException}. So do values nested deeper than the calling thread's stack can decode or map,
   * which on a small stack can be fewer than {@value V3SnowpipeAvroValueMapper#MAX_DEPTH} levels.
   */
  @Override
  public SchemaAndValue toConnectData(String topic, byte[] value) {
    return toConnectData(topic, null, value);
  }

  @Override
  public SchemaAndValue toConnectData(String topic, Headers headers, byte[] value) {
    if (deserializer == null) {
      throw new IllegalStateException(getClass().getName() + " is not configured");
    }
    if (value == null) {
      return SchemaAndValue.NULL;
    }
    Object datum;
    try {
      if (readerSchema == null) {
        datum =
            headers == null
                ? deserializer.deserialize(topic, value)
                : deserializer.deserialize(topic, headers, value);
      } else {
        datum =
            headers == null
                ? deserializer.deserialize(topic, value, readerSchema)
                : deserializer.deserialize(topic, headers, value, readerSchema);
      }
    } catch (RuntimeException | StackOverflowError e) {
      throw new DataException("Failed to deserialize Avro data for topic " + topic, e);
    }
    if (datum == null) {
      return SchemaAndValue.NULL;
    }
    if (!(datum instanceof GenericRecord)) {
      throw new DataException(
          "Expected an Avro record for topic " + topic + " but got " + datum.getClass().getName());
    }
    GenericRecord record = (GenericRecord) datum;
    try {
      V3SnowpipeAvroRecord converted = new V3SnowpipeAvroRecord(schemaId(value));
      V3SnowpipeAvroValueMapper.putFields(record.getSchema(), record, converted);
      return new SchemaAndValue(null, converted);
    } catch (RuntimeException | StackOverflowError e) {
      throw new DataException("Failed to convert Avro record for topic " + topic, e);
    }
  }

  /** The writer schema id in a Confluent-framed payload the deserializer has accepted. */
  private static int schemaId(byte[] value) {
    return ByteBuffer.wrap(value, 1, Integer.BYTES).getInt();
  }

  /** Always throws: this converter only reads records. */
  @Override
  public byte[] fromConnectData(
      String topic, org.apache.kafka.connect.data.Schema schema, Object value) {
    throw new UnsupportedOperationException(
        getClass().getName() + " only converts records read from Kafka");
  }

  /** Closes the Schema Registry client. Safe to call more than once. */
  @Override
  public void close() {
    if (deserializer != null) {
      deserializer.close();
      deserializer = null;
    }
  }

  private static void requireFalse(Map<String, Object> configs, String name) {
    Object configured = configs.get(name);
    if (configured != null && !"false".equalsIgnoreCase(configured.toString().trim())) {
      throw new ConfigException(name, configured, "must be false for this converter");
    }
    configs.put(name, false);
  }

  private static Schema parseReaderSchema(Object configured) {
    if (configured == null) {
      return null;
    }
    if (!(configured instanceof String)) {
      throw new ConfigException(READER_SCHEMA_CONFIG, configured, "must be an Avro schema in JSON");
    }
    Schema parsed;
    try {
      parsed = new Schema.Parser().parse((String) configured);
    } catch (AvroRuntimeException e) {
      ConfigException error =
          new ConfigException(
              READER_SCHEMA_CONFIG, configured, "is not a valid Avro schema: " + e.getMessage());
      error.initCause(e);
      throw error;
    }
    if (parsed.getType() != Schema.Type.RECORD) {
      throw new ConfigException(READER_SCHEMA_CONFIG, configured, "must be an Avro record schema");
    }
    return parsed;
  }
}
