package com.snowflake.kafka.connector.records;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.snowflake.ingest.streaming.SdkRowSerializer;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.Rule;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleKind;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleMode;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * Limits and edge cases where {@link V3SnowpipeAvroConverter} must match what Kafka Connector v3
 * did: which inputs it rejects, and what it stores for a record without a key.
 */
class V3SnowpipeAvroConverterLimitsTest {
  private static final String TOPIC = "topic";
  private static final long LARGE_STACK_BYTES = 64L << 20;

  private MockSchemaRegistryClient registry;
  private KafkaAvroSerializer valueSerializer;
  private KafkaAvroSerializer keySerializer;

  @BeforeEach
  void setUp() {
    registry = new MockSchemaRegistryClient();
    valueSerializer = new KafkaAvroSerializer(registry);
    valueSerializer.configure(registryConfig(), false);
    keySerializer = new KafkaAvroSerializer(registry);
    keySerializer.configure(registryConfig(), true);
  }

  @Test
  void missingKeyStoresAnEmptyKeyAndSchemaIdZero() {
    V3SnowpipeAvroConverter keyConverter = converter(true);

    SchemaAndValue converted = keyConverter.toConnectData(TOPIC, null);

    Map<String, Object> metadata =
        metadata(new SinkRecord(TOPIC, 0, converted.schema(), converted.value(), null, null, 0));
    assertEquals(Collections.emptyMap(), metadata.get("key"));
    assertEquals(0, metadata.get("key_schema_id"));
  }

  /**
   * KC v3.5.7 wrote this Snowpipe row for a null value: {@code
   * {"content":{},"meta":{"topic":"t","offset":5,"partition":0,"schema_id":0}}}.
   */
  @Test
  void missingValueStoresAnEmptyDocumentAndSchemaIdZero() {
    SchemaAndValue converted = converter(false).toConnectData(TOPIC, null);

    assertEquals("{}", content(converted));
    Map<String, Object> metadata =
        metadata(new SinkRecord(TOPIC, 0, null, null, converted.schema(), converted.value(), 5));
    assertEquals(0, metadata.get("schema_id"));
    assertEquals(5L, metadata.get("offset"));
  }

  @Test
  void keyConverterLooksUpTheSchemaUnderTheKeySubject() throws Exception {
    MockSchemaRegistryClient client = spy(registry);
    V3SnowpipeAvroConverter keyConverter = new V3SnowpipeAvroConverter(client);
    keyConverter.configure(registryConfig(), true);
    GenericRecord key = new GenericData.Record(oneStringField());
    key.put("v", "k");

    keyConverter.toConnectData(TOPIC, keySerializer.serialize(TOPIC, key));

    verify(client).getSchemaBySubjectAndId(eq(TOPIC + "-key"), anyInt());
  }

  @Test
  void dataContractRulesInTheSchemaAreNotExecuted() throws Exception {
    Rule rule =
        new Rule(
            "check",
            null,
            RuleKind.CONDITION,
            RuleMode.READ,
            "CEL",
            null,
            null,
            "false",
            null,
            "ERROR",
            false);
    Schema schema = oneStringField();
    int id =
        registry.register(
            TOPIC + "-value",
            new AvroSchema(
                schema.toString(),
                Collections.emptyList(),
                Collections.emptyMap(),
                null,
                new RuleSet(null, Collections.singletonList(rule)),
                null,
                false));
    GenericRecord record = new GenericData.Record(schema);
    record.put("v", "x");
    byte[] payload = valueSerializer.serialize(TOPIC, record);

    SchemaAndValue converted = converter(false).toConnectData(TOPIC, payload);

    assertEquals("{\"v\":\"x\"}", content(converted));
    assertTrue(id > 0);
  }

  @Test
  void valuesNestedMoreThan999LevelsAreRejectedWhateverTheContainer() throws Throwable {
    int max = V3SnowpipeAvroValueMapper.MAX_DEPTH;
    onLargeStack(
        () -> {
          // A record, array, map, or plain fixed each count as one level.
          assertDepthLimit(Container.NONE, false, max, max + 1);
          assertDepthLimit(Container.NONE, true, max - 1, max);
          assertDepthLimit(Container.ARRAY, false, (max + 1) / 2, (max + 1) / 2 + 1);
          assertDepthLimit(Container.MAP, false, (max + 1) / 2, (max + 1) / 2 + 1);
        });
  }

  @Test
  void keysNestedOneLevelLessThanValuesAreRejected() throws Throwable {
    int max = V3SnowpipeAvroValueMapper.MAX_DEPTH;
    onLargeStack(
        () -> {
          Schema node = nodeSchema();
          V3SnowpipeAvroConverter keyConverter = converter(true);
          keyConverter.toConnectData(TOPIC, serializeKey(chain(node, max - 1)));
          assertThrows(
              DataException.class,
              () -> keyConverter.toConnectData(TOPIC, serializeKey(chain(node, max))));
        });
  }

  @Test
  void fieldNamesAndMapKeysOver50000CharactersAreRejected() throws Throwable {
    for (int length : new int[] {50_000, 50_001}) {
      String name = "n".repeat(length);
      Schema fieldSchema =
          SchemaBuilder.record("Long").namespace("t").fields().requiredInt(name).endRecord();
      GenericRecord byField = new GenericData.Record(fieldSchema);
      byField.put(name, 1);
      Schema mapSchema =
          SchemaBuilder.record("M")
              .namespace("t")
              .fields()
              .name("m")
              .type()
              .map()
              .values()
              .intType()
              .noDefault()
              .endRecord();
      GenericRecord byKey = new GenericData.Record(mapSchema);
      byKey.put("m", Collections.singletonMap(name, 1));

      for (GenericRecord record : Arrays.asList(byField, byKey)) {
        Executable convert =
            () -> converter(false).toConnectData(TOPIC, valueSerializer.serialize(TOPIC, record));
        if (length <= 50_000) {
          convert.execute();
        } else {
          assertThrows(DataException.class, convert);
        }
      }
    }
  }

  @Test
  void decimalsOver1000DigitsAreRejected() throws Throwable {
    for (int scale : new int[] {0, 1, 1000}) {
      Schema decimal =
          LogicalTypes.decimal(2000, scale).addToSchema(Schema.create(Schema.Type.BYTES));
      Schema schema =
          SchemaBuilder.record("D")
              .namespace("t")
              .fields()
              .name("v")
              .type(decimal)
              .noDefault()
              .endRecord();
      for (int digits : new int[] {1000, 1001}) {
        GenericRecord record = new GenericData.Record(schema);
        record.put("v", ByteBuffer.wrap(new BigInteger("9".repeat(digits)).toByteArray()));
        Executable convert =
            () -> converter(false).toConnectData(TOPIC, valueSerializer.serialize(TOPIC, record));
        if (digits <= 1000) {
          convert.execute();
        } else {
          assertThrows(DataException.class, convert, "scale " + scale);
        }
      }
    }
  }

  @Test
  void decimalsBeyondTheDoubleRangeAreStoredAsText() throws Exception {
    Schema decimal = LogicalTypes.decimal(400, 1).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema schema =
        SchemaBuilder.record("D")
            .namespace("t")
            .fields()
            .name("v")
            .type(decimal)
            .noDefault()
            .endRecord();
    for (String sign : new String[] {"", "-"}) {
      GenericRecord record = new GenericData.Record(schema);
      record.put("v", ByteBuffer.wrap(new BigInteger(sign + "1" + "0".repeat(311)).toByteArray()));

      SchemaAndValue converted =
          converter(false).toConnectData(TOPIC, valueSerializer.serialize(TOPIC, record));

      assertEquals("{\"v\":\"" + sign + "Infinity\"}", content(converted));
    }
  }

  @Test
  void stringsAndBytesOver20MillionCharactersAreRejected() throws Throwable {
    Schema schema =
        SchemaBuilder.record("S")
            .namespace("t")
            .fields()
            .requiredString("s")
            .requiredBytes("b")
            .endRecord();
    for (int length : new int[] {20_000_000, 20_000_001}) {
      GenericRecord record = new GenericData.Record(schema);
      record.put("s", "s".repeat(length));
      record.put("b", ByteBuffer.wrap(new byte[0]));
      GenericRecord withBytes = new GenericData.Record(schema);
      withBytes.put("s", "");
      withBytes.put("b", ByteBuffer.wrap(new byte[length]));

      for (GenericRecord candidate : Arrays.asList(record, withBytes)) {
        Executable map =
            () ->
                V3SnowpipeAvroValueMapper.putFields(
                    schema, candidate, new LinkedHashMap<>(), false);
        if (length <= 20_000_000) {
          map.execute();
        } else {
          assertThrows(IllegalArgumentException.class, map);
        }
      }
    }
  }

  @Test
  void bytesAreReadFromTheBufferPosition() {
    Schema decimal = LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema schema =
        SchemaBuilder.record("Row")
            .namespace("t")
            .fields()
            .requiredBytes("b")
            .name("d")
            .type(decimal)
            .noDefault()
            .endRecord();
    GenericRecord record = new GenericData.Record(schema);
    record.put("b", ByteBuffer.wrap(new byte[] {'x', 'a', 'b', 'y'}, 1, 2));
    record.put("d", ByteBuffer.wrap(new byte[] {9, 0x04, (byte) 0xD2, 9}, 1, 2));

    Map<String, Object> mapped = new LinkedHashMap<>();
    V3SnowpipeAvroValueMapper.putFields(schema, record, mapped, false);

    assertEquals("ab", mapped.get("b"));
    assertEquals(12.34, mapped.get("d"));
  }

  private enum Container {
    NONE,
    ARRAY,
    MAP
  }

  /**
   * Converts a chain of {@code accepted} records, each reached through {@code container}, and then
   * a longer chain that must fail. The last record holds a plain fixed when {@code fixedLeaf}.
   */
  private void assertDepthLimit(Container container, boolean fixedLeaf, int accepted, int rejected)
      throws Exception {
    Schema fixed = Schema.createFixed("Fx", null, "t", 1);
    Schema node = Schema.createRecord("Node", null, "t", false);
    Schema next =
        container == Container.ARRAY
            ? Schema.createArray(node)
            : container == Container.MAP ? Schema.createMap(node) : node;
    node.setFields(
        Collections.singletonList(
            new Schema.Field(
                "next",
                Schema.createUnion(Schema.create(Schema.Type.NULL), fixed, next),
                null,
                Schema.Field.NULL_DEFAULT_VALUE)));
    V3SnowpipeAvroConverter converter = converter(false);
    converter.toConnectData(
        TOPIC, valueSerializer.serialize(TOPIC, chain(node, container, fixedLeaf, accepted)));
    assertThrows(
        DataException.class,
        () ->
            converter.toConnectData(
                TOPIC,
                valueSerializer.serialize(TOPIC, chain(node, container, fixedLeaf, rejected))));
  }

  private static GenericRecord chain(
      Schema node, Container container, boolean fixedLeaf, int depth) {
    Schema fixed = node.getField("next").schema().getTypes().get(1);
    Object tail = fixedLeaf ? new GenericData.Fixed(fixed, new byte[] {1}) : null;
    GenericRecord head = null;
    for (int i = 0; i < depth; i++) {
      GenericRecord record = new GenericData.Record(node);
      Object child = i == 0 ? tail : head;
      if (i > 0 && container == Container.ARRAY) {
        child = new ArrayList<>(Collections.singletonList(head));
      } else if (i > 0 && container == Container.MAP) {
        child = new HashMap<>(Collections.singletonMap("k", head));
      }
      record.put("next", child);
      head = record;
    }
    return head;
  }

  private static GenericRecord chain(Schema node, int depth) {
    return chain(node, Container.NONE, false, depth);
  }

  private byte[] serializeKey(GenericRecord record) {
    return keySerializer.serialize(TOPIC, record);
  }

  private static Schema nodeSchema() {
    return SchemaBuilder.record("Node")
        .namespace("t")
        .fields()
        .name("next")
        .type()
        .unionOf()
        .nullType()
        .and()
        .type("t.Node")
        .endUnion()
        .nullDefault()
        .endRecord();
  }

  private static Schema oneStringField() {
    return SchemaBuilder.record("Row").namespace("t").fields().requiredString("v").endRecord();
  }

  private V3SnowpipeAvroConverter converter(boolean isKey) {
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(registry);
    converter.configure(registryConfig(), isKey);
    return converter;
  }

  private static Map<String, Object> metadata(SinkRecord record) {
    return SnowflakeSinkRecord.from(
            record, new SnowflakeMetadataConfig(), Instant.EPOCH, false, true)
        .getMetadata();
  }

  private static String content(SchemaAndValue converted) {
    SinkRecord record =
        new SinkRecord(TOPIC, 0, null, null, converted.schema(), converted.value(), 0);
    return SdkRowSerializer.serializeColumnValue(
        SnowflakeSinkRecord.from(record, new SnowflakeMetadataConfig(), Instant.EPOCH, false, true)
            .getContentWithMetadata(true, false)
            .get("RECORD_CONTENT"));
  }

  private static Map<String, Object> registryConfig() {
    Map<String, Object> config = new HashMap<>();
    config.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://limits");
    return config;
  }

  private static void onLargeStack(Executable body) throws Throwable {
    Throwable[] failure = new Throwable[1];
    Thread thread =
        new Thread(
            null,
            () -> {
              try {
                body.execute();
              } catch (Throwable t) {
                failure[0] = t;
              }
            },
            "large-stack",
            LARGE_STACK_BYTES);
    thread.start();
    thread.join();
    if (failure[0] != null) {
      throw failure[0];
    }
  }
}
