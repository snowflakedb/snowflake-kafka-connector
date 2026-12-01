package com.snowflake.kafka.connector.records;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.snowflake.ingest.streaming.SdkRowSerializer;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPInputStream;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

/**
 * Replays Confluent Avro messages recorded with the RECORD_CONTENT that Kafka Connector v3.5.7
 * staged for them, and checks that {@link V3SnowpipeAvroConverter} produces a document Snowflake
 * stores as the same VARIANT.
 *
 * <p>Each line of the resource holds the writer schema, an optional reader schema, the message
 * bytes, and either the v3 RECORD_CONTENT text or no text when v3 rejected the message. The v3
 * texts were captured by running v3's {@code SnowflakeAvroConverter} and record service on the same
 * bytes with the same schemas. The messages cover every Avro type and logical type, nested and
 * recursive schemas, unions, schema evolution, boundary numbers, and malformed input.
 */
class V3SnowpipeAvroGoldenTest {
  private static final String RESOURCE = "v3-snowpipe-avro-golden.jsonl.gz";
  private static final String TOPIC = "topic";
  private static final int MAX_REPORTED_FAILURES = 20;

  // The corpus has values nested up to the converter's depth limit, which need more stack to decode
  // than a test thread has by default.
  private static final long STACK_BYTES = 64L << 20;

  @Test
  void recordContentMatchesKc3ForRecordedMessages() throws Throwable {
    Throwable[] failure = new Throwable[1];
    Thread thread =
        new Thread(
            null,
            () -> {
              try {
                replayRecordedMessages();
              } catch (Throwable t) {
                failure[0] = t;
              }
            },
            "golden-replay",
            STACK_BYTES);
    thread.start();
    thread.join();
    if (failure[0] != null) {
      throw failure[0];
    }
  }

  private void replayRecordedMessages() throws Exception {
    Map<Integer, String> schemas = new HashMap<>();
    MockSchemaRegistryClient registry =
        new MockSchemaRegistryClient() {
          @Override
          public ParsedSchema getSchemaById(int id) {
            return new V3SnowpipeAvroSchemas.LenientAvroSchema(schemas.get(id));
          }

          @Override
          public ParsedSchema getSchemaBySubjectAndId(String subject, int id) {
            return new V3SnowpipeAvroSchemas.LenientAvroSchema(schemas.get(id));
          }
        };
    Map<String, V3SnowpipeAvroConverter> converters = new HashMap<>();
    ObjectMapper json = new ObjectMapper();
    List<String> failures = new ArrayList<>();
    int cases = 0;
    int rejected = 0;

    try (InputStream resource = getClass().getResourceAsStream(RESOURCE);
        BufferedReader lines =
            new BufferedReader(
                new InputStreamReader(new GZIPInputStream(resource), StandardCharsets.UTF_8))) {
      String line;
      while ((line = lines.readLine()) != null) {
        JsonNode golden = json.readTree(line);
        String name = golden.get("name").asText();
        cases++;
        schemas.put(golden.get("id").asInt(), golden.get("writer").asText());
        String reader = golden.hasNonNull("reader") ? golden.get("reader").asText() : null;
        byte[] payload = Base64.getDecoder().decode(golden.get("payload").asText());

        String actual;
        try {
          V3SnowpipeAvroConverter converter =
              converters.computeIfAbsent(String.valueOf(reader), r -> converter(registry, reader));
          actual = recordContent(converter, payload);
        } catch (DataException | ConfigException e) {
          actual = null;
        } catch (RuntimeException e) {
          failures.add(
              name
                  + ": unexpected "
                  + e.toString().substring(0, Math.min(200, e.toString().length())));
          continue;
        }

        if (!golden.hasNonNull("v3")) {
          rejected++;
          if (actual != null) {
            failures.add(name + ": v3 rejected the message but v4 produced " + actual);
          }
        } else if (actual == null) {
          failures.add(name + ": v3 produced " + golden.get("v3").asText() + " but v4 rejected it");
        } else if (!VariantText.of(golden.get("v3").asText()).equals(VariantText.of(actual))) {
          failures.add(
              name + ": v3 produced " + golden.get("v3").asText() + " but v4 produced " + actual);
        }
      }
    }

    assertTrue(cases > 5000, "corpus unexpectedly small: " + cases);
    assertTrue(rejected > 100, "corpus has too few rejected messages: " + rejected);
    assertEquals(
        List.of(),
        failures.subList(0, Math.min(failures.size(), MAX_REPORTED_FAILURES)),
        failures.size() + " of " + cases + " cases differ from v3");
  }

  private static V3SnowpipeAvroConverter converter(
      MockSchemaRegistryClient registry, String reader) {
    V3SnowpipeAvroConverter converter = new V3SnowpipeAvroConverter(registry);
    Map<String, Object> config = new HashMap<>();
    config.put("schema.registry.url", "http://127.0.0.1:1");
    if (reader != null) {
      config.put("reader.schema", reader);
    }
    converter.configure(config, false);
    return converter;
  }

  /** Returns RECORD_CONTENT as the Snowpipe Streaming SDK serializes it, or null if broken. */
  private static String recordContent(V3SnowpipeAvroConverter converter, byte[] payload) {
    SchemaAndValue converted = converter.toConnectData(TOPIC, payload);
    SinkRecord sinkRecord =
        new SinkRecord(TOPIC, 0, null, null, converted.schema(), converted.value(), 0);
    SnowflakeSinkRecord record =
        SnowflakeSinkRecord.from(
            sinkRecord, new SnowflakeMetadataConfig(), Instant.EPOCH, false, true);
    if (record.isBroken()) {
      return null;
    }
    return SdkRowSerializer.serializeColumnValue(
        record.getContentWithMetadata(true, false).get("RECORD_CONTENT"));
  }
}
