package com.snowflake.kafka.connector.records;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.snowflake.ingest.streaming.SdkRowSerializer;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.NameValidator;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Schemas Kafka Connector v3 (Avro 1.11) accepted that Avro 1.12 rejects: a namespace is not
 * checked, while record, enum, and fixed names, field names, and enum symbols still are.
 */
class V3SnowpipeAvroNamespaceTest {
  private static final String TOPIC = "topic";

  private MockSchemaRegistryClient registry;

  @BeforeEach
  void setUp() {
    registry = new MockSchemaRegistryClient();
  }

  @Test
  void namespacesThatAreNotIdentifiersAreAccepted() throws Exception {
    for (String namespace : new String[] {"com.my-company", "com.1abc", "a b", "com.$x", ".lead"}) {
      String schema =
          "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\""
              + namespace
              + "\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}";

      assertEquals("{\"a\":1}", convert(schema, null), namespace);
    }
  }

  @Test
  void qualifiedNamesWithNamespacesThatAreNotIdentifiersAreAccepted() throws Exception {
    String schema =
        "{\"type\":\"record\",\"name\":\"my-co.R\",\"fields\":["
            + "{\"name\":\"a\",\"type\":{\"type\":\"enum\",\"name\":\"x-y.E\",\"symbols\":[\"A\"]}}]}";

    assertEquals("{\"a\":\"A\"}", convert(schema, null));
  }

  @Test
  void aReaderSchemaNamespaceThatIsNotAnIdentifierIsAccepted() throws Exception {
    String writer =
        "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"com.my-company\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"int\"},{\"name\":\"b\",\"type\":\"int\"}]}";
    String reader =
        "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"com.my-company\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"int\"}]}";

    assertEquals("{\"a\":1}", convert(writer, reader));
  }

  @Test
  void namesThatAreNotIdentifiersAreStillRejected() {
    String[] schemas = {
      "{\"type\":\"record\",\"name\":\"my-name\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}",
      "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"a-b\",\"type\":\"int\"}]}",
      "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"a\",\"type\":"
          + "{\"type\":\"enum\",\"name\":\"E\",\"symbols\":[\"x-y\"]}}]}",
      "{\"type\":\"record\",\"name\":\"R\",\"fields\":[{\"name\":\"a\",\"type\":"
          + "{\"type\":\"fixed\",\"name\":\"1F\",\"size\":1}}]}"
    };
    for (String schema : schemas) {
      assertThrows(Exception.class, () -> convert(schema, null), schema);
    }
  }

  @Test
  void aReaderSchemaWithAnInvalidNameIsAConfigurationError() {
    String reader =
        "{\"type\":\"record\",\"name\":\"my-name\",\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}";
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(registry);
    Map<String, Object> config = config();
    config.put(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, reader);

    assertThrows(
        org.apache.kafka.common.config.ConfigException.class,
        () -> converter.configure(config, false));
  }

  @Test
  void theConvertersOwnRegistryClientParsesSchemasLeniently() throws Exception {
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter();
    converter.configure(config(), false);
    MockSchemaRegistryClient client =
        (MockSchemaRegistryClient)
            io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry.getClientForScope(
                "namespace-test");
    String text =
        "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"com.my-company\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"int\"}]}";
    ParsedSchema parsed = client.parseSchema("AVRO", text, java.util.Collections.emptyList()).get();
    int id = client.register(TOPIC + "-value", parsed);

    SchemaAndValue converted = converter.toConnectData(TOPIC, payload(text, id));

    assertEquals("{\"a\":1}", content(converted));
  }

  private String convert(String writerSchema, String readerSchema) throws Exception {
    int id =
        registry.register(
            TOPIC + "-value", new V3SnowpipeAvroSchemas.LenientAvroSchema(writerSchema));
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(registry);
    Map<String, Object> config = config();
    if (readerSchema != null) {
      config.put(V3SnowpipeAvroConverter.READER_SCHEMA_CONFIG, readerSchema);
    }
    converter.configure(config, false);
    return content(converter.toConnectData(TOPIC, payload(writerSchema, id)));
  }

  private static byte[] payload(String writerSchema, int id) throws Exception {
    Schema writer = new Schema.Parser(NameValidator.NO_VALIDATION).parse(writerSchema);
    GenericRecord record = new GenericData.Record(writer);
    for (Schema.Field field : writer.getFields()) {
      Schema type = field.schema();
      record.put(
          field.name(),
          type.getType() == Schema.Type.ENUM
              ? new GenericData.EnumSymbol(type, type.getEnumSymbols().get(0))
              : type.getType() == Schema.Type.FIXED
                  ? new GenericData.Fixed(type, new byte[type.getFixedSize()])
                  : (Object) 1);
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0);
    out.write(ByteBuffer.allocate(4).putInt(id).array());
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    new GenericDatumWriter<Object>(writer).write(record, encoder);
    encoder.flush();
    return out.toByteArray();
  }

  private static String content(SchemaAndValue converted) {
    SinkRecord record =
        new SinkRecord(TOPIC, 0, null, null, converted.schema(), converted.value(), 0);
    return SdkRowSerializer.serializeColumnValue(
        SnowflakeSinkRecord.from(record, new SnowflakeMetadataConfig(), Instant.EPOCH, false, true)
            .getContentWithMetadata(true, false)
            .get("RECORD_CONTENT"));
  }

  private static Map<String, Object> config() {
    Map<String, Object> config = new HashMap<>();
    config.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://namespace-test");
    return config;
  }
}
