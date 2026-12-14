package com.snowflake.kafka.connector.records;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.snowflake.kafka.connector.Utils;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class V3SnowpipeAvroConverterTest {

  private static final String TOPIC = "topic";
  private static final String ORDERS = "orders-7f3a";
  private static final String EVENT_READER =
      "{\"type\":\"record\",\"name\":\"Event\",\"namespace\":\"t\",\"fields\":["
          + "{\"name\":\"id\",\"type\":\"string\"},"
          + "{\"name\":\"count\",\"type\":\"long\"},"
          + "{\"name\":\"ratio\",\"type\":\"double\"},"
          + "{\"name\":\"source\",\"type\":\"string\",\"default\":\"legacy\"}]}";

  // Same settings as the Snowpipe Streaming SDK row serializer.
  private static final ObjectMapper SDK_MAPPER =
      JsonMapper.builder()
          .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
          .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
          .configure(SerializationFeature.INDENT_OUTPUT, false)
          .configure(MapperFeature.ACCEPT_CASE_INSENSITIVE_PROPERTIES, true)
          .build();

  // Compares numbers exactly so a precision difference is not hidden by double parsing.
  private static final ObjectMapper EXACT =
      JsonMapper.builder()
          .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
          .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
          .build();

  // Deep enough for MAX_DEPTH levels of nesting on any platform's default thread stack size.
  private static final long LARGE_STACK_BYTES = 64L << 20;

  // Overflows within about 70 levels of nesting, far below MAX_DEPTH, even after JIT compilation.
  private static final long SMALL_STACK_BYTES = 192L << 10;

  private MockSchemaRegistryClient registry;
  private KafkaAvroSerializer serializer;
  private V3SnowpipeAvroReferenceDecoder reference;

  @BeforeEach
  void setUp() {
    registry = new MockSchemaRegistryClient();
    serializer = new KafkaAvroSerializer(registry);
    serializer.configure(registryConfig(), false);
    reference = new V3SnowpipeAvroReferenceDecoder(registry);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("corpus")
  void recordContentMatchesKc3(String name, Schema fieldSchema, Object fieldValue)
      throws Exception {
    Schema schema =
        SchemaBuilder.record("Row")
            .namespace("t")
            .fields()
            .name("v")
            .type(fieldSchema)
            .noDefault()
            .endRecord();
    GenericRecord record = new GenericData.Record(schema);
    record.put("v", fieldValue);

    assertRecordContentMatchesKc3(
        converter(Collections.emptyMap()), serializer.serialize(TOPIC, record), null);
  }

  static Stream<Arguments> corpus() {
    Schema fixed4 = Schema.createFixed("F4", null, "t", 4);
    Schema color = Schema.createEnum("Color", null, "t", Arrays.asList("RED", "GREEN"));
    Schema cat =
        SchemaBuilder.record("Cat").namespace("t").fields().requiredString("name").endRecord();
    Schema dog = SchemaBuilder.record("Dog").namespace("t").fields().requiredInt("age").endRecord();
    Schema multi =
        Schema.createUnion(
            Schema.create(Schema.Type.NULL),
            Schema.create(Schema.Type.STRING),
            Schema.create(Schema.Type.INT));
    Schema nullableString =
        Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING));
    Schema nestedWithUnion =
        SchemaBuilder.record("Customer")
            .namespace("t")
            .fields()
            .name("email")
            .type(multi)
            .noDefault()
            .name("address")
            .type(
                SchemaBuilder.record("Address")
                    .namespace("t")
                    .fields()
                    .requiredString("city")
                    .endRecord())
            .noDefault()
            .endRecord();
    Schema node =
        SchemaBuilder.record("Node")
            .namespace("t")
            .fields()
            .requiredInt("value")
            .name("next")
            .type()
            .unionOf()
            .nullType()
            .and()
            .type("t.Node")
            .endUnion()
            .nullDefault()
            .endRecord();
    Schema decimalBytes = LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema decimal38 = LogicalTypes.decimal(38, 10).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema decimalFixed =
        LogicalTypes.decimal(9, 3).addToSchema(Schema.createFixed("D8", null, "t", 8));
    Schema integerDecimalFixed =
        LogicalTypes.decimal(18, 0).addToSchema(Schema.createFixed("I8", null, "t", 8));

    GenericRecord catValue = new GenericData.Record(cat);
    catValue.put("name", "Tom");
    GenericRecord dogValue = new GenericData.Record(dog);
    dogValue.put("age", 3);
    GenericRecord customer = new GenericData.Record(nestedWithUnion);
    customer.put("email", "a@b.c");
    GenericRecord address = new GenericData.Record(nestedWithUnion.getField("address").schema());
    address.put("city", "Paris");
    customer.put("address", address);
    GenericRecord tail = new GenericData.Record(node);
    tail.put("value", 2);
    tail.put("next", null);
    GenericRecord head = new GenericData.Record(node);
    head.put("value", 1);
    head.put("next", tail);
    Map<String, Object> unionMap = new LinkedHashMap<>();
    unionMap.put("s", "x");
    unionMap.put("i", 5);
    unionMap.put("n", null);

    return Stream.of(
        Arguments.of("int", Schema.create(Schema.Type.INT), 7),
        Arguments.of("long", Schema.create(Schema.Type.LONG), 9_000_000_000L),
        Arguments.of("float", Schema.create(Schema.Type.FLOAT), 1.5f),
        Arguments.of("double", Schema.create(Schema.Type.DOUBLE), 0.1),
        Arguments.of("boolean", Schema.create(Schema.Type.BOOLEAN), true),
        Arguments.of(
            "string with escapes", Schema.create(Schema.Type.STRING), "café \"q\" \\ \n \u0001 😀"),
        Arguments.of(
            "bytes",
            Schema.create(Schema.Type.BYTES),
            ByteBuffer.wrap("hiÿ".getBytes(StandardCharsets.ISO_8859_1))),
        Arguments.of("fixed", fixed4, new GenericData.Fixed(fixed4, new byte[] {1, -1, 0, 127})),
        Arguments.of("enum", color, new GenericData.EnumSymbol(color, "GREEN")),
        Arguments.of(
            "uuid",
            LogicalTypes.uuid().addToSchema(Schema.create(Schema.Type.STRING)),
            "123e4567-e89b-12d3-a456-426614174000"),
        Arguments.of("nullable union with value", nullableString, "v"),
        Arguments.of("nullable union with null", nullableString, null),
        Arguments.of("multi-type union string branch", multi, "m"),
        Arguments.of("multi-type union int branch", multi, 42),
        Arguments.of("union of named records", Schema.createUnion(cat, dog), dogValue),
        Arguments.of("nested record with multi-type union", nestedWithUnion, customer),
        Arguments.of("recursive record", node, head),
        Arguments.of(
            "array of multi-type unions", Schema.createArray(multi), Arrays.asList("x", 5, null)),
        Arguments.of("map of multi-type unions", Schema.createMap(multi), unionMap),
        Arguments.of(
            "empty array",
            Schema.createArray(Schema.create(Schema.Type.LONG)),
            Collections.emptyList()),
        Arguments.of(
            "empty map", Schema.createMap(Schema.create(Schema.Type.LONG)), Collections.emptyMap()),
        Arguments.of("decimal", decimalBytes, unscaled("12345.67")),
        Arguments.of("negative decimal", decimalBytes, unscaled("-0.05")),
        Arguments.of(
            "38-digit decimal", decimal38, unscaled("1234567890123456789012345678.0123456789")),
        Arguments.of(
            "decimal on fixed",
            decimalFixed,
            new GenericData.Fixed(decimalFixed, fixedUnscaled("-123456.789", 8))),
        Arguments.of("decimal without scale", integerDecimal(10), unscaled("12345")),
        Arguments.of(
            "decimal without scale at long max",
            integerDecimal(19),
            unscaled(String.valueOf(Long.MAX_VALUE))),
        Arguments.of(
            "decimal without scale past long min",
            integerDecimal(20),
            unscaled("-9223372036854775809")),
        Arguments.of(
            "nullable decimal without scale",
            Schema.createUnion(Schema.create(Schema.Type.NULL), integerDecimal(10)),
            unscaled("12")),
        Arguments.of(
            "38-digit decimal without scale",
            integerDecimal(38),
            unscaled("12345678901234567890123456789012345678")),
        Arguments.of(
            "decimal without scale on fixed",
            integerDecimalFixed,
            new GenericData.Fixed(integerDecimalFixed, fixedUnscaled("-42", 8))),
        Arguments.of(
            "decimal rendered with an exponent",
            LogicalTypes.decimal(12, 10).addToSchema(Schema.create(Schema.Type.BYTES)),
            unscaled("0.0000000001")),
        Arguments.of("decimal zero with scale", decimalBytes, unscaled("0.00")),
        Arguments.of(
            "date", LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)), 19737),
        Arguments.of(
            "time-millis",
            LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT)),
            37_800_000),
        Arguments.of(
            "time-micros",
            LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG)),
            37_800_000_123L),
        Arguments.of(
            "timestamp-millis",
            LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG)),
            1_705_312_800_000L),
        Arguments.of(
            "timestamp-micros",
            LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG)),
            1_705_312_800_000_123L),
        Arguments.of(
            "local-timestamp-millis",
            LogicalTypes.localTimestampMillis().addToSchema(Schema.create(Schema.Type.LONG)),
            1_705_312_800_000L),
        Arguments.of(
            "local-timestamp-micros",
            LogicalTypes.localTimestampMicros().addToSchema(Schema.create(Schema.Type.LONG)),
            1_705_312_800_000_123L),
        Arguments.of("double NaN", Schema.create(Schema.Type.DOUBLE), Double.NaN),
        Arguments.of(
            "double positive infinity",
            Schema.create(Schema.Type.DOUBLE),
            Double.POSITIVE_INFINITY),
        Arguments.of(
            "double negative infinity",
            Schema.create(Schema.Type.DOUBLE),
            Double.NEGATIVE_INFINITY),
        Arguments.of(
            "float positive infinity", Schema.create(Schema.Type.FLOAT), Float.POSITIVE_INFINITY),
        Arguments.of("float not exactly representable", Schema.create(Schema.Type.FLOAT), 0.1f),
        Arguments.of("float NaN", Schema.create(Schema.Type.FLOAT), Float.NaN),
        Arguments.of(
            "float negative infinity", Schema.create(Schema.Type.FLOAT), Float.NEGATIVE_INFINITY),
        Arguments.of("float max", Schema.create(Schema.Type.FLOAT), Float.MAX_VALUE),
        Arguments.of("double large exponent", Schema.create(Schema.Type.DOUBLE), 1e20),
        Arguments.of("int min", Schema.create(Schema.Type.INT), Integer.MIN_VALUE),
        Arguments.of("long max", Schema.create(Schema.Type.LONG), Long.MAX_VALUE),
        Arguments.of("empty string", Schema.create(Schema.Type.STRING), ""),
        Arguments.of("empty bytes", Schema.create(Schema.Type.BYTES), ByteBuffer.wrap(new byte[0])),
        Arguments.of("bytes with every byte value", Schema.create(Schema.Type.BYTES), allBytes()),
        Arguments.of(
            "multi-type union float branch",
            Schema.createUnion(
                Schema.create(Schema.Type.NULL),
                Schema.create(Schema.Type.FLOAT),
                Schema.create(Schema.Type.DOUBLE)),
            0.1f),
        Arguments.of(
            "nullable decimal",
            Schema.createUnion(Schema.create(Schema.Type.NULL), decimalBytes),
            unscaled("-1.50")),
        Arguments.of(
            "zero decimal with scale",
            LogicalTypes.decimal(10, 10).addToSchema(Schema.create(Schema.Type.BYTES)),
            unscaled("0E-10")),
        Arguments.of(
            "decimal rendered in scientific notation",
            LogicalTypes.decimal(10, 9).addToSchema(Schema.create(Schema.Type.BYTES)),
            unscaled("0.000000012")),
        Arguments.of(
            "nullable enum",
            Schema.createUnion(Schema.create(Schema.Type.NULL), color),
            new GenericData.EnumSymbol(color, "RED")),
        Arguments.of(
            "nullable fixed",
            Schema.createUnion(Schema.create(Schema.Type.NULL), fixed4),
            new GenericData.Fixed(fixed4, new byte[] {-128, 0, 1, 2})),
        Arguments.of(
            "array of record unions",
            Schema.createArray(Schema.createUnion(Schema.create(Schema.Type.NULL), cat, dog)),
            Arrays.asList(catValue, null, dogValue)),
        Arguments.of(
            "map of record unions",
            Schema.createMap(Schema.createUnion(cat, dog)),
            Collections.singletonMap("pet", catValue)),
        Arguments.of(
            "map of bytes",
            Schema.createMap(Schema.create(Schema.Type.BYTES)),
            Collections.singletonMap(
                "k", ByteBuffer.wrap(new byte[] {0, 10, (byte) 0x80, (byte) 0xe9}))));
  }

  /** {@code RECORD_CONTENT} captured verbatim from the KC v3.5.7 {@code SnowflakeAvroConverter}. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("kc3GoldenRecords")
  void recordContentEqualsCapturedKc3Output(String name, GenericRecord record, String kc3)
      throws Exception {
    assertEquals(
        kc3,
        recordContentJson(converter(Collections.emptyMap()), serializer.serialize(TOPIC, record)));
  }

  static Stream<Arguments> kc3GoldenRecords() {
    Schema multi =
        Schema.createUnion(
            Schema.create(Schema.Type.NULL),
            Schema.create(Schema.Type.STRING),
            Schema.create(Schema.Type.INT));
    Schema fixed4 = Schema.createFixed("F4", null, "t", 4);
    Schema cust =
        SchemaBuilder.record("Cust")
            .namespace("t")
            .fields()
            .name("email")
            .type(multi)
            .noDefault()
            .endRecord();
    Schema example =
        SchemaBuilder.record("Example")
            .namespace("t")
            .fields()
            .name("amt")
            .type(LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES)))
            .noDefault()
            .name("b")
            .type(Schema.create(Schema.Type.BYTES))
            .noDefault()
            .name("cust")
            .type(cust)
            .noDefault()
            .name("d")
            .type(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT)))
            .noDefault()
            .name("f")
            .type(fixed4)
            .noDefault()
            .name("id")
            .type(Schema.create(Schema.Type.STRING))
            .noDefault()
            .name("tags")
            .type(Schema.createArray(multi))
            .noDefault()
            .name("tm")
            .type(LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT)))
            .noDefault()
            .name("ts")
            .type(LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG)))
            .noDefault()
            .name("v")
            .type(multi)
            .noDefault()
            .endRecord();
    GenericRecord custValue = new GenericData.Record(cust);
    custValue.put("email", "a@b.c");
    GenericRecord exampleValue = new GenericData.Record(example);
    exampleValue.put("amt", unscaled("12345.67"));
    exampleValue.put("b", ByteBuffer.wrap("hiÿ".getBytes(StandardCharsets.ISO_8859_1)));
    exampleValue.put("cust", custValue);
    exampleValue.put("d", 19737);
    exampleValue.put("f", new GenericData.Fixed(fixed4, new byte[] {1, -1, 0, 127}));
    exampleValue.put("id", "a");
    exampleValue.put("tags", Arrays.asList("x", 5, null));
    exampleValue.put("tm", 37_800_000);
    exampleValue.put("ts", 1_705_312_800_000L);
    exampleValue.put("v", "m");

    Schema decimal10 = LogicalTypes.decimal(10, 0).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema decimal38 = LogicalTypes.decimal(38, 0).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema floatSchema = Schema.create(Schema.Type.FLOAT);
    Schema doubleSchema = Schema.create(Schema.Type.DOUBLE);
    return Stream.of(
        Arguments.of(
            "PR description example row",
            exampleValue,
            "{\"amt\":12345.67,\"b\":\"hiÿ\",\"cust\":{\"email\":\"a@b.c\"},\"d\":19737,"
                + "\"f\":[1,-1,0,127],\"id\":\"a\",\"tags\":[\"x\",5,null],\"tm\":37800000,"
                + "\"ts\":1705312800000,\"v\":\"m\"}"),
        Arguments.of("float 0.1", row(floatSchema, 0.1f), "{\"v\":0.1}"),
        Arguments.of("float NaN", row(floatSchema, Float.NaN), "{\"v\":\"NaN\"}"),
        Arguments.of(
            "float negative infinity",
            row(floatSchema, Float.NEGATIVE_INFINITY),
            "{\"v\":\"-Infinity\"}"),
        Arguments.of("float negative zero", row(floatSchema, -0.0f), "{\"v\":-0.0}"),
        Arguments.of("double negative zero", row(doubleSchema, -0.0), "{\"v\":-0.0}"),
        Arguments.of("double 1e20", row(doubleSchema, 1e20), "{\"v\":1.0E20}"),
        Arguments.of(
            "zero decimal with scale",
            row(
                LogicalTypes.decimal(10, 10).addToSchema(Schema.create(Schema.Type.BYTES)),
                unscaled("0E-10")),
            "{\"v\":0.0}"),
        Arguments.of("decimal(10, 0)", row(decimal10, unscaled("12345")), "{\"v\":12345}"),
        Arguments.of(
            "decimal(38, 0)",
            row(decimal38, unscaled("12345678901234567890123456789012345678")),
            "{\"v\":12345678901234567890123456789012345678}"));
  }

  @Test
  void readerSchemaOutputEqualsCapturedKc3Output() throws Exception {
    Schema writer =
        SchemaBuilder.record("Event")
            .namespace("t")
            .fields()
            .requiredString("id")
            .requiredString("dropped")
            .requiredInt("count")
            .requiredInt("ratio")
            .endRecord();
    GenericRecord record = new GenericData.Record(writer);
    record.put("id", "e1");
    record.put("dropped", "gone");
    record.put("count", 3);
    record.put("ratio", 2);

    assertEquals(
        "{\"id\":\"e1\",\"count\":3,\"ratio\":2.0,\"source\":\"legacy\"}",
        recordContentJson(
            converter(
                Collections.singletonMap(
                    V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, EVENT_READER)),
            serializer.serialize(TOPIC, record)));
  }

  @Test
  void headersOverloadMatchesKc3WithAndWithoutReaderSchema() throws Exception {
    Schema writer =
        SchemaBuilder.record("Event")
            .namespace("t")
            .fields()
            .requiredString("id")
            .requiredString("dropped")
            .requiredInt("count")
            .requiredInt("ratio")
            .endRecord();
    GenericRecord record = new GenericData.Record(writer);
    record.put("id", "e1");
    record.put("dropped", "gone");
    record.put("count", 3);
    record.put("ratio", 2);
    byte[] payload = serializer.serialize(TOPIC, record);
    RecordHeaders headers = new RecordHeaders();
    headers.add("h", "x".getBytes(StandardCharsets.UTF_8));

    Map<String, Object> plain = new LinkedHashMap<>();
    plain.put("id", "e1");
    plain.put("dropped", "gone");
    plain.put("count", 3);
    plain.put("ratio", 2);
    assertEquals(
        plain, converter(Collections.emptyMap()).toConnectData(TOPIC, headers, payload).value());

    Map<String, Object> projected = new LinkedHashMap<>();
    projected.put("id", "e1");
    projected.put("count", 3L);
    projected.put("ratio", 2.0);
    projected.put("source", "legacy");
    assertEquals(
        projected,
        converter(
                Collections.singletonMap(
                    V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, EVENT_READER))
            .toConnectData(TOPIC, headers, payload)
            .value());
    assertNullValue(converter(Collections.emptyMap()).toConnectData(TOPIC, headers, null));
  }

  @Test
  void reconfiguringWithANewReaderSchemaTakesEffect() throws Exception {
    Schema writer =
        SchemaBuilder.record("Event")
            .namespace("t")
            .fields()
            .requiredString("id")
            .requiredString("dropped")
            .requiredInt("count")
            .requiredInt("ratio")
            .endRecord();
    GenericRecord record = new GenericData.Record(writer);
    record.put("id", "e1");
    record.put("dropped", "gone");
    record.put("count", 3);
    record.put("ratio", 2);
    byte[] payload = serializer.serialize(TOPIC, record);
    String idOnly =
        "{\"type\":\"record\",\"name\":\"Event\",\"namespace\":\"t\",\"fields\":["
            + "{\"name\":\"id\",\"type\":\"string\"}]}";
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(registry);
    Map<String, Object> config = registryConfig();
    config.put(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, EVENT_READER);
    converter.configure(config, false);

    config.put(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, idOnly);
    converter.configure(config, false);
    assertEquals(
        Collections.singletonMap("id", "e1"), converter.toConnectData(TOPIC, payload).value());

    converter.configure(registryConfig(), false);
    assertEquals(4, ((Map<?, ?>) converter.toConnectData(TOPIC, payload).value()).size());
  }

  @Test
  void nonStringReaderSchemaFailsAtConfigure() {
    Map<String, Object> config = registryConfig();
    config.put(
        V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, new Schema.Parser().parse(EVENT_READER));
    assertThrows(
        ConfigException.class,
        () -> new V3SnowpipeAvroConverter(registry).configure(config, false));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("settingsThatMustBeFalse")
  void anyTrueSpellingOfAForcedSettingIsRejected(String name) {
    for (Object on : Arrays.asList(Boolean.TRUE, "TRUE", " true ", "True", "yes")) {
      Map<String, Object> config = registryConfig();
      config.put(name, on);
      assertThrows(
          ConfigException.class,
          () -> new V3SnowpipeAvroConverter(registry).configure(config, false),
          "accepted " + name + "=" + on);
    }
    for (Object off : Arrays.asList(Boolean.FALSE, "false", "FALSE", " false ")) {
      Map<String, Object> config = registryConfig();
      config.put(name, off);
      new V3SnowpipeAvroConverter(registry).configure(config, false);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("failuresThatNameTheTopic")
  void failuresNameTheTopic(
      String name, String readerSchema, Function<KafkaAvroSerializer, byte[]> payloadFactory) {
    byte[] payload = payloadFactory.apply(serializer);
    Map<String, String> config =
        readerSchema == null
            ? Collections.emptyMap()
            : Collections.singletonMap(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, readerSchema);
    V3SnowpipeAvroConverter converter = converter(config);
    DataException withoutHeaders =
        assertThrows(DataException.class, () -> converter.toConnectData(ORDERS, payload));
    assertTrue(withoutHeaders.getMessage().contains(ORDERS), withoutHeaders.getMessage());
    DataException withHeaders =
        assertThrows(
            DataException.class,
            () -> converter.toConnectData(ORDERS, new RecordHeaders(), payload));
    assertTrue(withHeaders.getMessage().contains(ORDERS), withHeaders.getMessage());
  }

  static Stream<Arguments> failuresThatNameTheTopic() {
    Schema decimal = LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema schema =
        SchemaBuilder.record("Row")
            .namespace("t")
            .fields()
            .name("v")
            .type(decimal)
            .noDefault()
            .endRecord();
    GenericRecord emptyDecimal = new GenericData.Record(schema);
    emptyDecimal.put("v", ByteBuffer.wrap(new byte[0]));
    Schema event =
        SchemaBuilder.record("Event").namespace("t").fields().requiredString("id").endRecord();
    GenericRecord eventValue = new GenericData.Record(event);
    eventValue.put("id", "e1");
    String unresolvable =
        "{\"type\":\"record\",\"name\":\"Event\",\"namespace\":\"t\",\"fields\":["
            + "{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"required\",\"type\":\"int\"}]}";
    return Stream.of(
        Arguments.of(
            "not framed",
            null,
            (Function<KafkaAvroSerializer, byte[]>)
                s -> "{\"a\":1}".getBytes(StandardCharsets.UTF_8)),
        Arguments.of(
            "unknown schema id",
            null,
            (Function<KafkaAvroSerializer, byte[]>) s -> new byte[] {0, 0, 0, 0x7f, 0x7f, 2, 'x'}),
        Arguments.of(
            "not a record",
            null,
            (Function<KafkaAvroSerializer, byte[]>) s -> s.serialize(ORDERS, "s")),
        Arguments.of(
            "unmappable value",
            null,
            (Function<KafkaAvroSerializer, byte[]>) s -> s.serialize(ORDERS, emptyDecimal)),
        Arguments.of(
            "reader schema can't be resolved",
            unresolvable,
            (Function<KafkaAvroSerializer, byte[]>) s -> s.serialize(ORDERS, eventValue)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("moreNonRecordValues")
  void moreNonRecordValuesAreRejected(String name, Schema schema, Object datum) throws Exception {
    byte[] payload = framed(schema, datum);
    assertThrows(
        DataException.class, () -> converter(Collections.emptyMap()).toConnectData(TOPIC, payload));
  }

  static Stream<Arguments> moreNonRecordValues() {
    Schema fixed4 = Schema.createFixed("F4", null, "t", 4);
    Schema color = Schema.createEnum("Color", null, "t", Arrays.asList("RED", "GREEN"));
    return Stream.of(
        Arguments.of("boolean", Schema.create(Schema.Type.BOOLEAN), true),
        Arguments.of("double", Schema.create(Schema.Type.DOUBLE), 1.5),
        Arguments.of(
            "array", Schema.createArray(Schema.create(Schema.Type.INT)), Arrays.asList(1, 2)),
        Arguments.of(
            "map",
            Schema.createMap(Schema.create(Schema.Type.INT)),
            Collections.singletonMap("a", 1)),
        Arguments.of("enum", color, new GenericData.EnumSymbol(color, "RED")),
        Arguments.of("fixed", fixed4, new GenericData.Fixed(fixed4, new byte[4])));
  }

  @Test
  void topLevelNullAvroValueIsRejectedLikeKc3() throws Exception {
    byte[] payload = framed(Schema.create(Schema.Type.NULL), null);
    assertThrows(
        DataException.class, () -> converter(Collections.emptyMap()).toConnectData(TOPIC, payload));
  }

  @Test
  void oneConverterServesSeveralTopics() throws Exception {
    Schema a = SchemaBuilder.record("A").namespace("t").fields().requiredInt("x").endRecord();
    Schema b = SchemaBuilder.record("B").namespace("t").fields().requiredString("y").endRecord();
    GenericRecord ra = new GenericData.Record(a);
    ra.put("x", 1);
    GenericRecord rb = new GenericData.Record(b);
    rb.put("y", "z");
    V3SnowpipeAvroConverter converter = converter(Collections.emptyMap());

    assertEquals(
        Collections.singletonMap("x", 1),
        converter.toConnectData("ta", serializer.serialize("ta", ra)).value());
    assertEquals(
        Collections.singletonMap("y", "z"),
        converter.toConnectData("tb", serializer.serialize("tb", rb)).value());
  }

  @Test
  void mappingLeavesByteBuffersUnread() {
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
    record.put("b", ByteBuffer.wrap(new byte[] {'h', 'i'}));
    record.put("d", unscaled("1.25"));

    Map<String, Object> first = new LinkedHashMap<>();
    V3SnowpipeAvroValueMapper.putFields(schema, record, first, false);
    Map<String, Object> second = new LinkedHashMap<>();
    V3SnowpipeAvroValueMapper.putFields(schema, record, second, false);
    assertEquals(first, second);
    assertEquals(2, ((ByteBuffer) record.get("b")).remaining());
  }

  private String recordContentJson(V3SnowpipeAvroConverter converter, byte[] payload)
      throws Exception {
    SchemaAndValue converted = converter.toConnectData(TOPIC, payload);
    SinkRecord sinkRecord =
        new SinkRecord(TOPIC, 0, null, null, converted.schema(), converted.value(), 0);
    return SDK_MAPPER.writeValueAsString(
        SnowflakeSinkRecord.from(sinkRecord, new SnowflakeMetadataConfig(), false, false)
            .getContent()
            .get(Utils.TABLE_COLUMN_CONTENT));
  }

  private byte[] framed(Schema schema, Object datum) throws Exception {
    int id = registry.register(TOPIC + "-value", new AvroSchema(schema));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0);
    out.write(ByteBuffer.allocate(4).putInt(id).array());
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    new GenericDatumWriter<Object>(schema).write(datum, encoder);
    encoder.flush();
    return out.toByteArray();
  }

  private static GenericRecord row(Schema fieldSchema, Object value) {
    Schema schema =
        SchemaBuilder.record("Row")
            .namespace("t")
            .fields()
            .name("v")
            .type(fieldSchema)
            .noDefault()
            .endRecord();
    GenericRecord record = new GenericData.Record(schema);
    record.put("v", value);
    return record;
  }

  private static ByteBuffer allBytes() {
    byte[] bytes = new byte[256];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) i;
    }
    return ByteBuffer.wrap(bytes);
  }

  @Test
  void readerSchemaProjectsAndFillsDefaultsLikeKc3() throws Exception {
    Schema writer =
        SchemaBuilder.record("Event")
            .namespace("t")
            .fields()
            .requiredString("id")
            .requiredString("dropped")
            .requiredInt("count")
            .requiredInt("ratio")
            .endRecord();
    String readerJson =
        "{\"type\":\"record\",\"name\":\"Event\",\"namespace\":\"t\",\"fields\":["
            + "{\"name\":\"id\",\"type\":\"string\"},"
            + "{\"name\":\"count\",\"type\":\"long\"},"
            + "{\"name\":\"ratio\",\"type\":\"double\"},"
            + "{\"name\":\"source\",\"type\":\"string\",\"default\":\"legacy\"}]}";
    GenericRecord record = new GenericData.Record(writer);
    record.put("id", "e1");
    record.put("dropped", "gone");
    record.put("count", 3);
    record.put("ratio", 2);

    V3SnowpipeAvroConverter converter =
        converter(
            Collections.singletonMap(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, readerJson));
    JsonNode actual =
        assertRecordContentMatchesKc3(
            converter, serializer.serialize(TOPIC, record), new Schema.Parser().parse(readerJson));

    assertEquals(
        "{\"id\":\"e1\",\"count\":3,\"ratio\":2,\"source\":\"legacy\"}", actual.toString());
  }

  @Test
  void interleavedSchemaVersionsEachMatchKc3() throws Exception {
    Schema v1 =
        SchemaBuilder.record("Evolving").namespace("t").fields().requiredString("a").endRecord();
    Schema v2 =
        SchemaBuilder.record("Evolving")
            .namespace("t")
            .fields()
            .requiredString("a")
            .name("b")
            .type()
            .unionOf()
            .nullType()
            .and()
            .stringType()
            .and()
            .intType()
            .endUnion()
            .nullDefault()
            .endRecord();
    GenericRecord r1 = new GenericData.Record(v1);
    r1.put("a", "one");
    GenericRecord r2 = new GenericData.Record(v2);
    r2.put("a", "two");
    r2.put("b", 2);
    V3SnowpipeAvroConverter converter = converter(Collections.emptyMap());

    for (GenericRecord record : Arrays.asList(r1, r2, r1, r2)) {
      assertRecordContentMatchesKc3(converter, serializer.serialize(TOPIC, record), null);
    }
  }

  @Test
  void defaultConstructorReadsFromConfiguredRegistry() throws Exception {
    String scope = "v3-snowpipe-avro-default-constructor";
    Map<String, Object> config = new HashMap<>();
    config.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://" + scope);
    KafkaAvroSerializer scopedSerializer = new KafkaAvroSerializer();
    scopedSerializer.configure(config, false);
    Schema schema =
        SchemaBuilder.record("Row")
            .namespace("t")
            .fields()
            .name("v")
            .type()
            .unionOf()
            .nullType()
            .and()
            .stringType()
            .and()
            .intType()
            .endUnion()
            .nullDefault()
            .endRecord();
    GenericRecord record = new GenericData.Record(schema);
    record.put("v", "m");
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter();
    converter.configure(config, false);
    try {
      SchemaAndValue converted =
          converter.toConnectData(TOPIC, scopedSerializer.serialize(TOPIC, record));

      assertNull(converted.schema());
      assertEquals(Collections.singletonMap("v", "m"), converted.value());
    } finally {
      MockSchemaRegistry.dropScope(scope);
    }
  }

  @Test
  void nullPayloadIsAnEmptyNullValueRecordWithSchemaIdZero() {
    assertNullValue(converter(Collections.emptyMap()).toConnectData(TOPIC, null));
  }

  @Test
  void recordWithNoFieldsIsNotANullValue() throws Exception {
    GenericRecord empty =
        new GenericData.Record(SchemaBuilder.record("Empty").namespace("t").fields().endRecord());

    SchemaAndValue converted =
        converter(Collections.emptyMap()).toConnectData(TOPIC, serializer.serialize(TOPIC, empty));

    assertEquals(Collections.emptyMap(), converted.value());
    assertFalse(V3SnowpipeAvroConverter.isNullValue(converted.value()));
  }

  @Test
  void nullValueRecordChangedAfterConversionIsNotANullValue() {
    SchemaAndValue converted = converter(Collections.emptyMap()).toConnectData(TOPIC, null);
    @SuppressWarnings("unchecked")
    Map<String, Object> value = (Map<String, Object>) converted.value();
    value.put("added", 1);

    assertFalse(V3SnowpipeAvroConverter.isNullValue(value));
  }

  @Test
  void otherValuesAreNotNullValues() {
    assertFalse(V3SnowpipeAvroConverter.isNullValue(null));
    assertFalse(V3SnowpipeAvroConverter.isNullValue(Collections.emptyMap()));
  }

  private static void assertNullValue(SchemaAndValue converted) {
    assertNull(converted.schema());
    assertEquals(Collections.emptyMap(), converted.value());
    assertEquals(0, ((V3SnowpipeAvroRecord) converted.value()).schemaId());
    assertTrue(V3SnowpipeAvroConverter.isNullValue(converted.value()));
  }

  @Test
  void payloadWithoutConfluentFramingFails() {
    byte[] notFramed = "{\"a\":1}".getBytes(StandardCharsets.UTF_8);
    assertThrows(
        DataException.class,
        () -> converter(Collections.emptyMap()).toConnectData(TOPIC, notFramed));
  }

  @Test
  void unknownSchemaIdFails() {
    byte[] unknownId = {0, 0, 0, 0x7f, 0x7f, 2, 'x'};
    assertThrows(
        DataException.class,
        () -> converter(Collections.emptyMap()).toConnectData(TOPIC, unknownId));
  }

  @Test
  void invalidReaderSchemaFailsAtConfigure() {
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(registry);
    Map<String, Object> config = registryConfig();
    config.put(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, "{not a schema");
    assertThrows(ConfigException.class, () -> converter.configure(config, false));
  }

  @Test
  void missingRegistryUrlFailsAtConfigure() {
    assertThrows(
        ConfigException.class,
        () -> new V3SnowpipeAvroConverter().configure(new HashMap<>(), false));
  }

  @Test
  void serializingIsRejected() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> converter(Collections.emptyMap()).fromConnectData(TOPIC, null, "x"));
  }

  @Test
  void ruleExecutorDiscoveryIsOffByDefaultAndUserValueWins() {
    Map<String, Object> unset = new HashMap<>();
    assertEquals(
        false,
        V3SnowpipeAvroConverter.withDefaults(unset)
            .get(AbstractKafkaSchemaSerDeConfig.RULE_SERVICE_LOADER_ENABLE));
    assertTrue(unset.isEmpty());
    Map<String, Object> userSet = new HashMap<>();
    userSet.put(AbstractKafkaSchemaSerDeConfig.RULE_SERVICE_LOADER_ENABLE, true);
    assertEquals(
        true,
        V3SnowpipeAvroConverter.withDefaults(userSet)
            .get(AbstractKafkaSchemaSerDeConfig.RULE_SERVICE_LOADER_ENABLE));
  }

  @Test
  void valueThatCannotBeMappedFailsWithDataException() {
    Schema decimal = LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema schema =
        SchemaBuilder.record("Row")
            .namespace("t")
            .fields()
            .name("v")
            .type(decimal)
            .noDefault()
            .endRecord();
    GenericRecord record = new GenericData.Record(schema);
    record.put("v", ByteBuffer.wrap(new byte[0]));
    byte[] payload = serializer.serialize(TOPIC, record);

    DataException e =
        assertThrows(
            DataException.class,
            () -> converter(Collections.emptyMap()).toConnectData(TOPIC, payload));
    assertTrue(e.getMessage().contains(TOPIC));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nonRecordValues")
  void nonRecordValuesAreRejected(String name, Object value) {
    byte[] payload = serializer.serialize(TOPIC, value);
    assertThrows(
        DataException.class, () -> converter(Collections.emptyMap()).toConnectData(TOPIC, payload));
  }

  static Stream<Arguments> nonRecordValues() {
    return Stream.of(
        Arguments.of("string", "s"),
        Arguments.of("int", 7),
        Arguments.of("bytes", ByteBuffer.wrap(new byte[] {1, 2})));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("settingsThatMustBeFalse")
  void settingsThatChangeTheRenderingCannotBeTurnedOn(String name) {
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(registry);
    Map<String, Object> on = registryConfig();
    on.put(name, "true");
    assertThrows(ConfigException.class, () -> converter.configure(on, false));

    Map<String, Object> off = registryConfig();
    off.put(name, false);
    new V3SnowpipeAvroConverter(registry).configure(off, false);
  }

  static Stream<Arguments> settingsThatMustBeFalse() {
    return Stream.of(
        Arguments.of(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG),
        Arguments.of(KafkaAvroDeserializerConfig.AVRO_USE_LOGICAL_TYPE_CONVERTERS_CONFIG),
        Arguments.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REFLECTION_CONFIG),
        Arguments.of(AbstractKafkaSchemaSerDeConfig.USE_LATEST_VERSION));
  }

  @Test
  void readingWithLatestSchemaMetadataIsRejected() {
    Map<String, Object> config = registryConfig();
    config.put(AbstractKafkaSchemaSerDeConfig.USE_LATEST_WITH_METADATA, "app=v2");
    assertThrows(
        ConfigException.class,
        () -> new V3SnowpipeAvroConverter(registry).configure(config, false));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("unusableReaderSchemas")
  void unusableReaderSchemaFailsAtConfigure(String name, String readerSchema) {
    Map<String, Object> config = registryConfig();
    config.put(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, readerSchema);
    assertThrows(
        ConfigException.class,
        () -> new V3SnowpipeAvroConverter(registry).configure(config, false));
  }

  static Stream<Arguments> unusableReaderSchemas() {
    return Stream.of(
        Arguments.of("not a record", "\"string\""),
        Arguments.of(
            "invalid default",
            "{\"type\":\"record\",\"name\":\"R\",\"fields\":"
                + "[{\"name\":\"a\",\"type\":\"int\",\"default\":\"x\"}]}"));
  }

  @Test
  void valuesNestedTooDeepForTheSdkFailWithDataException() throws Throwable {
    onStack(
        LARGE_STACK_BYTES,
        () -> {
          Schema node = nodeSchema();
          V3SnowpipeAvroConverter converter = converter(Collections.emptyMap());

          byte[] deepest =
              serializer.serialize(TOPIC, chain(node, V3SnowpipeAvroValueMapper.MAX_DEPTH));
          assertRecordContentMatchesKc3(converter, deepest, null);

          byte[] tooDeep =
              serializer.serialize(TOPIC, chain(node, V3SnowpipeAvroValueMapper.MAX_DEPTH + 1));
          DataException e =
              assertThrows(DataException.class, () -> converter.toConnectData(ORDERS, tooDeep));
          assertTrue(e.getMessage().contains(ORDERS), e.getMessage());
        });
  }

  @Test
  void valuesTooDeepForTheThreadStackFailWithDataException() throws Throwable {
    V3SnowpipeAvroConverter converter = converter(Collections.emptyMap());
    byte[][] deep = new byte[1][];
    onStack(
        LARGE_STACK_BYTES,
        () ->
            deep[0] =
                serializer.serialize(
                    TOPIC, chain(nodeSchema(), V3SnowpipeAvroValueMapper.MAX_DEPTH - 1)));

    onStack(
        SMALL_STACK_BYTES,
        () -> {
          DataException e =
              assertThrows(DataException.class, () -> converter.toConnectData(ORDERS, deep[0]));
          assertTrue(e.getMessage().contains(ORDERS), e.getMessage());
          assertTrue(e.getCause() instanceof StackOverflowError, String.valueOf(e.getCause()));
        });
  }

  /** Runs {@code body} on a thread with a {@code stackBytes} stack and rethrows its failure. */
  private static void onStack(long stackBytes, Executable body) throws Throwable {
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
            "stack-" + stackBytes,
            stackBytes);
    thread.start();
    thread.join();
    if (failure[0] != null) {
      throw failure[0];
    }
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

  private static GenericRecord chain(Schema node, int depth) {
    GenericRecord head = null;
    for (int i = 0; i < depth; i++) {
      GenericRecord next = new GenericData.Record(node);
      next.put("next", head);
      head = next;
    }
    return head;
  }

  @Test
  void convertingBeforeConfigureFails() {
    assertThrows(
        IllegalStateException.class,
        () -> new V3SnowpipeAvroConverter(registry).toConnectData(TOPIC, new byte[] {0}));
  }

  @Test
  void failedReconfigureKeepsThePreviousConfiguration() throws Exception {
    SchemaRegistryClient client = spy(registry);
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(client);
    converter.configure(registryConfig(), false);
    assertThrows(ConfigException.class, () -> converter.configure(new HashMap<>(), false));
    verify(client, never()).close();

    Schema schema =
        SchemaBuilder.record("Row").namespace("t").fields().requiredString("v").endRecord();
    GenericRecord record = new GenericData.Record(schema);
    record.put("v", "still works");
    assertRecordContentMatchesKc3(converter, serializer.serialize(TOPIC, record), null);
  }

  @Test
  void closeClosesTheRegistryClient() throws Exception {
    SchemaRegistryClient client = spy(registry);
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(client);
    converter.configure(registryConfig(), false);

    converter.close();

    verify(client).close();
  }

  @Test
  void reconfiguringClosesThePreviousClientAndCloseIsIdempotent() throws Exception {
    SchemaRegistryClient client = spy(registry);
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(client);
    converter.configure(registryConfig(), false);
    converter.configure(registryConfig(), false);
    verify(client, times(1)).close();

    converter.close();
    converter.close();
    verify(client, times(2)).close();
  }

  @Test
  void closeBeforeConfigureDoesNothing() {
    new V3SnowpipeAvroConverter(registry).close();
  }

  @Test
  void keyConverterStoresTheKeyInKc3ShapeInMetadata() throws Exception {
    Schema keySchema =
        SchemaBuilder.record("Key")
            .namespace("t")
            .fields()
            .requiredString("k")
            .name("u")
            .type()
            .unionOf()
            .nullType()
            .and()
            .stringType()
            .and()
            .intType()
            .endUnion()
            .nullDefault()
            .endRecord();
    GenericRecord key = new GenericData.Record(keySchema);
    key.put("k", "id1");
    key.put("u", 3);
    KafkaAvroSerializer keySerializer = new KafkaAvroSerializer(registry);
    keySerializer.configure(registryConfig(), true);
    V3SnowpipeAvroConverter keyConverter = new V3SnowpipeAvroConverter(registry);
    keyConverter.configure(registryConfig(), true);

    SchemaAndValue convertedKey =
        keyConverter.toConnectData(TOPIC, keySerializer.serialize(TOPIC, key));
    SinkRecord sinkRecord =
        new SinkRecord(TOPIC, 0, convertedKey.schema(), convertedKey.value(), null, null, 0);
    Map<String, Object> metadata =
        SnowflakeSinkRecord.from(sinkRecord, new SnowflakeMetadataConfig(), false, false)
            .getMetadata();

    Map<String, Object> expectedKey = new LinkedHashMap<>();
    expectedKey.put("k", "id1");
    expectedKey.put("u", 3);
    assertEquals(expectedKey, metadata.get("key"));
    assertEquals(
        registry.getId(TOPIC + "-key", new AvroSchema(keySchema)), metadata.get("key_schema_id"));
    assertNull(metadata.get("schema_id"));
  }

  @Test
  void writerSchemaIdIsStoredInMetadataLikeKc3() throws Exception {
    Schema writer =
        SchemaBuilder.record("Event")
            .namespace("t")
            .fields()
            .requiredString("id")
            .requiredString("dropped")
            .endRecord();
    String readerJson =
        "{\"type\":\"record\",\"name\":\"Event\",\"namespace\":\"t\",\"fields\":["
            + "{\"name\":\"id\",\"type\":\"string\"}]}";
    GenericRecord record = new GenericData.Record(writer);
    record.put("id", "e1");
    record.put("dropped", "gone");
    byte[] payload = serializer.serialize(TOPIC, record);
    V3SnowpipeAvroConverter converter =
        converter(
            Collections.singletonMap(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, readerJson));

    SchemaAndValue converted = converter.toConnectData(TOPIC, payload);
    SinkRecord sinkRecord =
        new SinkRecord(TOPIC, 0, null, "plain key", converted.schema(), converted.value(), 0);
    Map<String, Object> metadata =
        SnowflakeSinkRecord.from(sinkRecord, new SnowflakeMetadataConfig(), false, false)
            .getMetadata();

    assertEquals(
        registry.getId(TOPIC + "-value", new AvroSchema(writer)), metadata.get("schema_id"));
    assertNull(metadata.get("key_schema_id"));
  }

  @Test
  void schemaIdsAreDroppedForIcebergMetadata() throws Exception {
    Schema schema =
        SchemaBuilder.record("Row").namespace("t").fields().requiredString("v").endRecord();
    GenericRecord record = new GenericData.Record(schema);
    record.put("v", "x");
    SchemaAndValue converted =
        converter(Collections.emptyMap()).toConnectData(TOPIC, serializer.serialize(TOPIC, record));
    KafkaAvroSerializer keySerializer = new KafkaAvroSerializer(registry);
    keySerializer.configure(registryConfig(), true);
    V3SnowpipeAvroConverter keyConverter = new V3SnowpipeAvroConverter(registry);
    keyConverter.configure(registryConfig(), true);
    SchemaAndValue convertedKey =
        keyConverter.toConnectData(TOPIC, keySerializer.serialize(TOPIC, record));
    SinkRecord sinkRecord =
        new SinkRecord(
            TOPIC,
            0,
            convertedKey.schema(),
            convertedKey.value(),
            converted.schema(),
            converted.value(),
            0);
    SnowflakeSinkRecord snowflakeRecord =
        SnowflakeSinkRecord.from(sinkRecord, new SnowflakeMetadataConfig(), false, false);
    assertTrue(snowflakeRecord.getMetadata().containsKey("schema_id"));
    assertTrue(snowflakeRecord.getMetadata().containsKey("key_schema_id"));

    @SuppressWarnings("unchecked")
    Map<String, Object> icebergMetadata =
        (Map<String, Object>)
            snowflakeRecord.getContentWithMetadata(true, true).get(Utils.TABLE_COLUMN_METADATA);

    assertEquals(
        new HashSet<>(SnowflakeSinkRecord.ICEBERG_METADATA_FIELDS), icebergMetadata.keySet());
  }

  /**
   * Runs {@code payload} through the converter and the KC v4 {@code RECORD_CONTENT} path with
   * schematization off, and asserts the resulting document equals the KC v3 one exactly.
   */
  private JsonNode assertRecordContentMatchesKc3(
      V3SnowpipeAvroConverter converter, byte[] payload, Schema readerSchema) throws Exception {
    String expected = reference.decode(payload, readerSchema).toString();

    SchemaAndValue converted = converter.toConnectData(TOPIC, payload);
    SinkRecord sinkRecord =
        new SinkRecord(TOPIC, 0, null, null, converted.schema(), converted.value(), 0);
    SnowflakeSinkRecord snowflakeRecord =
        SnowflakeSinkRecord.from(sinkRecord, new SnowflakeMetadataConfig(), false, false);
    String actual =
        SDK_MAPPER.writeValueAsString(snowflakeRecord.getContent().get(Utils.TABLE_COLUMN_CONTENT));

    assertEquals(
        EXACT.readTree(expected),
        EXACT.readTree(actual),
        "expected " + expected + " but was " + actual);
    return EXACT.readTree(actual);
  }

  private V3SnowpipeAvroConverter converter(Map<String, String> extraConfig) {
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(registry);
    Map<String, Object> config = registryConfig();
    config.putAll(extraConfig);
    converter.configure(config, false);
    return converter;
  }

  private static Map<String, Object> registryConfig() {
    Map<String, Object> config = new HashMap<>();
    config.put(
        AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://v3-snowpipe-avro");
    return config;
  }

  private static Schema integerDecimal(int precision) {
    return LogicalTypes.decimal(precision, 0).addToSchema(Schema.create(Schema.Type.BYTES));
  }

  private static ByteBuffer unscaled(String decimal) {
    return ByteBuffer.wrap(new BigDecimal(decimal).unscaledValue().toByteArray());
  }

  private static byte[] fixedUnscaled(String decimal, int size) {
    byte[] raw = new BigDecimal(decimal).unscaledValue().toByteArray();
    byte[] padded = new byte[size];
    byte fill = (byte) (raw[0] < 0 ? -1 : 0);
    Arrays.fill(padded, 0, size - raw.length, fill);
    System.arraycopy(raw, 0, padded, size - raw.length, raw.length);
    return padded;
  }
}
