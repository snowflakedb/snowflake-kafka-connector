package com.snowflake.kafka.connector.records;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleMode;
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
 * record is resolved to (projection, defaults, aliases, and type promotion) before conversion. Data
 * Contracts rules attached to the writer schema, such as validation or field encryption, are never
 * run. Schema Registry connection, authentication, and TLS settings are the standard Confluent
 * deserializer properties.
 *
 * <p>Differences from Kafka Connector v3, which decoded with Avro 1.11:
 *
 * <ul>
 *   <li>Schemas that use a named type before its definition, or a union field default that is not
 *       of the first branch's type, are accepted instead of rejected.
 *   <li>A map whose keys are different invalid UTF-8 byte sequences that decode to the same string
 *       keeps one of the values, and which one can differ.
 *   <li>An array or map block count of {@code Long.MIN_VALUE} is accepted instead of rejected.
 * </ul>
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
  private boolean isKey;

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
    this.isKey = isKey;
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
            ? new RuleFreeDeserializer()
            : new RuleFreeDeserializer(registryOverride);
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
   * Converts a Confluent-framed Avro record. A null key or value payload is an empty document with
   * schema id 0, and a null value stays a null value for {@code behavior.on.null.values}. Malformed
   * payloads, unknown schema ids, Schema Registry failures, data that isn't an Avro record, records
   * that can't be resolved to the reader schema, values that can't be mapped, values nested more
   * than {@value V3SnowpipeAvroValueMapper#MAX_DEPTH} records, arrays, or maps deep, and values
   * over the length limits Kafka Connector v3 enforced (names and map keys of {@value
   * V3SnowpipeAvroValueMapper#MAX_NAME_LENGTH} characters, strings of {@value
   * V3SnowpipeAvroValueMapper#MAX_STRING_LENGTH} characters, numbers of {@value
   * V3SnowpipeAvroValueMapper#MAX_NUMBER_DIGITS} digits) throw {@link DataException}. So do values
   * nested deeper than the calling thread's stack can decode or map, which on a small stack can be
   * fewer than {@value V3SnowpipeAvroValueMapper#MAX_DEPTH} levels.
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
      // As in Kafka Connector v3, a missing key or value is stored as an empty document with
      // schema id 0 in RECORD_METADATA.
      return new SchemaAndValue(
          null, isKey ? new V3SnowpipeAvroRecord(0) : V3SnowpipeAvroRecord.nullValue());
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
    if (!(datum instanceof GenericRecord)) {
      throw new DataException(
          "Expected an Avro record for topic "
              + topic
              + " but got "
              + (datum == null ? "null" : datum.getClass().getName()));
    }
    GenericRecord record = (GenericRecord) datum;
    try {
      V3SnowpipeAvroRecord converted = new V3SnowpipeAvroRecord(schemaId(value));
      V3SnowpipeAvroValueMapper.putFields(record.getSchema(), record, converted, isKey);
      return new SchemaAndValue(null, converted);
    } catch (RuntimeException | StackOverflowError e) {
      throw new DataException("Failed to convert Avro record for topic " + topic, e);
    }
  }

  /**
   * Whether {@code value} is what this converter returns for a null value payload, so that {@code
   * behavior.on.null.values=IGNORE} skips it as Kafka Connector v3 did. A record with no fields is
   * not a null value.
   */
  public static boolean isNullValue(Object value) {
    return value instanceof V3SnowpipeAvroRecord && ((V3SnowpipeAvroRecord) value).isNullValue();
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

  /**
   * Deserializes without running Schema Registry Data Contracts rules attached to the writer
   * schema, so validation, transformation, and field decryption rules never change or reject a
   * record.
   */
  private static final class RuleFreeDeserializer extends KafkaAvroDeserializer {
    RuleFreeDeserializer() {}

    RuleFreeDeserializer(SchemaRegistryClient client) {
      super(client);
    }

    @Override
    protected void configureClientProperties(
        AbstractKafkaSchemaSerDeConfig config, SchemaProvider provider) {
      super.configureClientProperties(config, new V3SnowpipeAvroSchemas.Provider());
    }

    @Override
    protected Object executeRules(
        String subject,
        String topic,
        Headers headers,
        Object original,
        RuleMode ruleMode,
        ParsedSchema source,
        ParsedSchema target,
        Object message) {
      return message;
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
      parsed = V3SnowpipeAvroSchemas.parse((String) configured);
    } catch (AvroRuntimeException e) {
      ConfigException error =
          new ConfigException(
              READER_SCHEMA_CONFIG, configured, "is not a valid Avro schema: " + e.getMessage());
      error.initCause(e);
      throw error;
    }
    if (!isRecordOrUnionWithRecord(parsed)) {
      throw new ConfigException(
          READER_SCHEMA_CONFIG, configured, "must be an Avro record schema or a union with one");
    }
    return parsed;
  }

  private static boolean isRecordOrUnionWithRecord(Schema schema) {
    if (schema.getType() == Schema.Type.UNION) {
      return schema.getTypes().stream().anyMatch(branch -> branch.getType() == Schema.Type.RECORD);
    }
    return schema.getType() == Schema.Type.RECORD;
  }
}
