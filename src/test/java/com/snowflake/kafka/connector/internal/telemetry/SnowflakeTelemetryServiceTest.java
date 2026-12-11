package com.snowflake.kafka.connector.internal.telemetry;

import static com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams.KEY_CONVERTER;
import static com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams.VALUE_CONVERTER;
import static com.snowflake.kafka.connector.internal.telemetry.SnowflakeTelemetryService.INGESTION_METHOD;
import static com.snowflake.kafka.connector.internal.telemetry.SnowflakeTelemetryService.JDK_DISTRIBUTION;
import static com.snowflake.kafka.connector.internal.telemetry.SnowflakeTelemetryService.JDK_VERSION;
import static org.apache.kafka.connect.runtime.ConnectorConfig.TASKS_MAX_CONFIG;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.snowflake.ingest.streaming.ChannelStatus;
import com.snowflake.kafka.connector.ConnectorConfigTools;
import com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams;
import com.snowflake.kafka.connector.Utils;
import com.snowflake.kafka.connector.config.AuthenticatorType;
import com.snowflake.kafka.connector.internal.SnowflakeErrors;
import com.snowflake.kafka.connector.internal.TestUtils;
import com.snowflake.kafka.connector.internal.streaming.IngestionMethodConfig;
import com.snowflake.kafka.connector.internal.streaming.telemetry.SnowflakeTelemetryChannelCreation;
import com.snowflake.kafka.connector.internal.streaming.telemetry.SnowflakeTelemetryChannelStatus;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import net.snowflake.client.internal.jdbc.telemetry.Telemetry;
import net.snowflake.client.internal.jdbc.telemetry.TelemetryData;
import net.snowflake.client.jdbc.internal.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

public class SnowflakeTelemetryServiceTest {

  public static final String KAFKA_STRING_CONVERTER =
      "org.apache.kafka.connect.storage.StringConverter";
  public static final String KAFKA_CONFLUENT_AVRO_CONVERTER =
      "io.confluent.connect.avro.AvroConverter";
  private long startTime;
  private MockTelemetryClient mockTelemetryClient;

  @BeforeEach
  void setUp() {
    this.startTime = System.currentTimeMillis();
    this.mockTelemetryClient = new MockTelemetryClient();
  }

  @ParameterizedTest
  @EnumSource(value = IngestionMethodConfig.class)
  public void testReportKafkaConnectStart(IngestionMethodConfig ingestionMethodConfig) {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(KEY_CONVERTER, KAFKA_STRING_CONVERTER);
    connectorConfig.put(KafkaConnectorConfigParams.VALUE_CONVERTER, KAFKA_CONFLUENT_AVRO_CONVERTER);
    connectorConfig.put(KafkaConnectorConfigParams.TOPICS, "topic-a,topic-b");
    connectorConfig.put(TASKS_MAX_CONFIG, "4");
    connectorConfig.put(KafkaConnectorConfigParams.VALUE_CONVERTER_SCHEMAS_ENABLE, "true");
    connectorConfig.put(KafkaConnectorConfigParams.ERRORS_TOLERANCE_CONFIG, "all");
    connectorConfig.put(KafkaConnectorConfigParams.ERRORS_LOG_ENABLE_CONFIG, "true");
    connectorConfig.put(
        KafkaConnectorConfigParams.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG, "dlq");
    connectorConfig.put(KafkaConnectorConfigParams.BEHAVIOR_ON_NULL_VALUES, "IGNORE");
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_TOPICS2TABLE_MAP, "topic-a:table_a");
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_METADATA_ALL, "true");
    connectorConfig.put(KafkaConnectorConfigParams.JMX_OPT, "true");
    connectorConfig.put(KafkaConnectorConfigParams.ENABLE_MDC_LOGGING_CONFIG, "true");
    connectorConfig.put(
        KafkaConnectorConfigParams.ENABLE_TASK_FAIL_ON_AUTHORIZATION_ERRORS, "true");
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION, "server_side");
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_FEATURE_EVOLVE_SCHEMA, "true");
    connectorConfig.put(
        KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_CLIENT_SECRET, "test-client-secret");
    connectorConfig.put(
        KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_REFRESH_TOKEN, "test-refresh-token");
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_JDBC_MAP, "password=should-not-leak");
    connectorConfig.put(
        KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_CLIENT_PROVIDER_OVERRIDE_MAP,
        "max_client_lag:should-not-leak");
    connectorConfig.put("ssl.keystore.password", "should-not-leak");
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then
    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());

    JsonNode allNode = sentData.get(0).getMessage();
    assertEquals(
        SnowflakeTelemetryService.TelemetryType.KAFKA_START.toString(),
        allNode.get("type").asText());
    assertEquals("kafka_connector", allNode.get("source").asText());
    assertEquals(Utils.VERSION, allNode.get("version").asText());

    assertEquals(ingestionMethodConfig.toString(), sentTelemetryDataField(INGESTION_METHOD));

    JsonNode dataNode = allNode.get("data");
    assertTrue(
        dataNode.get(TelemetryConstants.START_TIME).asLong() <= System.currentTimeMillis()
            && dataNode.get(TelemetryConstants.START_TIME).asLong() >= this.startTime);

    assertNotNull(dataNode.get("jdk_version"));
    assertNotNull(dataNode.get("jdk_distribution"));

    validateKeyAndValueConverter(dataNode);

    List<String> allowedKeys =
        List.of(
            KafkaConnectorConfigParams.TOPICS,
            TASKS_MAX_CONFIG,
            KafkaConnectorConfigParams.VALUE_CONVERTER_SCHEMAS_ENABLE,
            KafkaConnectorConfigParams.ERRORS_TOLERANCE_CONFIG,
            KafkaConnectorConfigParams.ERRORS_LOG_ENABLE_CONFIG,
            KafkaConnectorConfigParams.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG,
            KafkaConnectorConfigParams.BEHAVIOR_ON_NULL_VALUES,
            KafkaConnectorConfigParams.SNOWFLAKE_TOPICS2TABLE_MAP,
            KafkaConnectorConfigParams.SNOWFLAKE_METADATA_ALL,
            KafkaConnectorConfigParams.JMX_OPT,
            KafkaConnectorConfigParams.ENABLE_MDC_LOGGING_CONFIG,
            KafkaConnectorConfigParams.ENABLE_TASK_FAIL_ON_AUTHORIZATION_ERRORS,
            KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION,
            KafkaConnectorConfigParams.CACHE_TABLE_EXISTS,
            KafkaConnectorConfigParams.CACHE_PIPE_EXISTS,
            KafkaConnectorConfigParams.SNOWFLAKE_FEATURE_EVOLVE_SCHEMA);
    List<String> omittedKeys =
        List.of(
            KafkaConnectorConfigParams.SNOWFLAKE_DATABASE_NAME,
            KafkaConnectorConfigParams.SNOWFLAKE_SCHEMA_NAME,
            KafkaConnectorConfigParams.SNOWFLAKE_URL_NAME,
            KafkaConnectorConfigParams.SNOWFLAKE_ROLE_NAME,
            KafkaConnectorConfigParams.SNOWFLAKE_USER_NAME,
            KafkaConnectorConfigParams.SNOWFLAKE_PRIVATE_KEY,
            KafkaConnectorConfigParams.SNOWFLAKE_PRIVATE_KEY_PASSPHRASE,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_CLIENT_SECRET,
            KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_REFRESH_TOKEN,
            KafkaConnectorConfigParams.SNOWFLAKE_JDBC_MAP,
            KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_CLIENT_PROVIDER_OVERRIDE_MAP,
            "ssl.keystore.password");
    for (String key : allowedKeys) {
      assertTrue(dataNode.has(key), () -> "expected allowlisted key to be copied through: " + key);
    }
    for (String key : omittedKeys) {
      assertFalse(
          dataNode.has(key), () -> "expected sensitive/untrusted key to be omitted: " + key);
    }
  }

  @Test
  public void testReportKafkaConnectStart_serviceOwnedKeysNotOverwrittenByConfig() {
    Map<String, String> connectorConfig = new HashMap<>();
    connectorConfig.put("app_name", "attacker-app");
    connectorConfig.put("task_id", "999");
    connectorConfig.put(TelemetryConstants.START_TIME, "0");
    connectorConfig.put("kafka_version", "bogus-kafka");
    connectorConfig.put(JDK_VERSION, "bogus-jdk");
    connectorConfig.put(JDK_DISTRIBUTION, "bogus-vendor");
    connectorConfig.put(INGESTION_METHOD, "snowpipe");

    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    long reportedStart = System.currentTimeMillis();
    snowflakeTelemetryService.reportKafkaConnectStart(reportedStart, connectorConfig);

    JsonNode dataNode =
        this.mockTelemetryClient.getSentTelemetryData().get(0).getMessage().get("data");
    assertEquals("TEST_APP", dataNode.get("app_name").asText());
    assertEquals("1", dataNode.get("task_id").asText());
    assertEquals(reportedStart, dataNode.get(TelemetryConstants.START_TIME).asLong());
    String kafkaVersion = dataNode.get("kafka_version").asText();
    assertNotEquals(KafkaVersionResolver.UNKNOWN, kafkaVersion);
    assertTrue(kafkaVersion.matches("\\d+\\.\\d+.*"), "unexpected Kafka version: " + kafkaVersion);
    assertEquals(System.getProperty("java.version"), dataNode.get(JDK_VERSION).asText());
    assertEquals(System.getProperty("java.vendor"), dataNode.get(JDK_DISTRIBUTION).asText());
    assertEquals(
        IngestionMethodConfig.SNOWPIPE_STREAMING.toString(),
        dataNode.get(INGESTION_METHOD).asText());
  }

  @Test
  public void testReportKafkaConnectStart_clientValidationExplicitlySet() {
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION, "server_side");
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());

    JsonNode dataNode = sentData.get(0).getMessage().get("data");
    assertEquals(
        "server_side", dataNode.get(KafkaConnectorConfigParams.SNOWFLAKE_VALIDATION).asText());
  }

  @Test
  public void testReportKafkaConnectStart_authenticatorTypeDefaultsToKeyPair() {
    // given: no authenticator configured, which is the documented default
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.remove(KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR);
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then: the default is reported explicitly rather than left absent
    assertEquals(
        AuthenticatorType.SNOWFLAKE_JWT.toConfigValue(),
        sentTelemetryDataField(SnowflakeTelemetryService.AUTHENTICATOR_TYPE));
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        // No space after the comma: ignoreLeadingAndTrailingWhitespace is false, so any space
        // would become part of the argument.
        "snowflake_jwt,snowflake_jwt",
        "SNOWFLAKE_JWT,snowflake_jwt",
        "Snowflake_Jwt,snowflake_jwt",
        "oauth,oauth",
        "OAUTH,oauth",
        "OAuth,oauth",
        "spcs,spcs",
        "SPCS,spcs",
        // Whitespace is trimmed, and blank is treated as unset. The flag must stay false, or JUnit
        // trims these arguments and the cases silently test nothing.
        "'  oauth  ',oauth",
        "'\t spcs ',spcs",
        "'   ',snowflake_jwt",
      },
      ignoreLeadingAndTrailingWhitespace = false)
  public void testReportKafkaConnectStart_authenticatorTypeIsNormalized(
      String configuredValue, String expectedReportedValue) {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR, configuredValue);
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then: case and whitespace variants collapse to the enum's config value
    assertEquals(
        expectedReportedValue,
        sentTelemetryDataField(SnowflakeTelemetryService.AUTHENTICATOR_TYPE));
  }

  @Test
  public void testReportKafkaConnectStart_emptyAuthenticatorIsTreatedAsUnset() {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR, "");
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then: an empty value means the key-pair default, not unknown
    assertEquals(
        AuthenticatorType.SNOWFLAKE_JWT.toConfigValue(),
        sentTelemetryDataField(SnowflakeTelemetryService.AUTHENTICATOR_TYPE));
  }

  /**
   * Totality: every {@link AuthenticatorType} must be reportable. A future ambient authenticator
   * (for example workload identity federation) added to that enum is then covered without touching
   * the telemetry code, and this test fails if it ever stops round-tripping.
   */
  @ParameterizedTest
  @EnumSource(value = AuthenticatorType.class)
  public void testReportKafkaConnectStart_everyAuthenticatorTypeRoundTrips(
      AuthenticatorType authenticatorType) {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(
        KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR, authenticatorType.toConfigValue());
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then
    assertEquals(
        authenticatorType.toConfigValue(),
        sentTelemetryDataField(SnowflakeTelemetryService.AUTHENTICATOR_TYPE));
  }

  /**
   * The {@code unknown} sentinel must stay distinct from every real authenticator, otherwise a
   * parsed value and a parse failure would be indistinguishable in telemetry. This is the invariant
   * the round-trip test above relies on, pinned once here rather than re-asserted per constant.
   */
  @Test
  public void testUnknownAuthenticatorTypeSentinelDoesNotCollideWithAnyEnumValue() {
    for (AuthenticatorType authenticatorType : AuthenticatorType.values()) {
      assertNotEquals(
          SnowflakeTelemetryService.UNKNOWN_AUTHENTICATOR_TYPE, authenticatorType.toConfigValue());
    }
  }

  @Test
  public void testReportKafkaConnectStart_unrecognizedAuthenticatorIsReportedAsUnknown() {
    // given: a value config validation rejects; telemetry must not be what fails
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR, "not_an_authenticator");
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then: reported as unknown, and the rejected input appears nowhere in the payload
    assertEquals(
        SnowflakeTelemetryService.UNKNOWN_AUTHENTICATOR_TYPE,
        sentTelemetryDataField(SnowflakeTelemetryService.AUTHENTICATOR_TYPE));
    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());
    assertFalse(sentData.get(0).getMessage().toString().contains("not_an_authenticator"));
  }

  @Test
  public void testReportKafkaConnectStart_configCannotSupplyAuthenticatorType() {
    // given: config carrying the telemetry field name itself, alongside a real authenticator
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR, "oauth");
    connectorConfig.put(SnowflakeTelemetryService.AUTHENTICATOR_TYPE, "spoofed");
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then: the resolved value is reported and the supplied value never reaches the payload
    assertEquals(
        AuthenticatorType.OAUTH.toConfigValue(),
        sentTelemetryDataField(SnowflakeTelemetryService.AUTHENTICATOR_TYPE));
    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());
    assertFalse(sentData.get(0).getMessage().toString().contains("spoofed"));
  }

  @Test
  public void testReportKafkaConnectStart_proxyConfigured() {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(
        KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_HOST, "myproxy.example.com");
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_PORT, "8080");
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then
    JsonNode dataNode =
        this.mockTelemetryClient.getSentTelemetryData().get(0).getMessage().get("data");
    assertTrue(dataNode.get("snowflake.https.proxy.configured").asBoolean());
  }

  @Test
  public void testReportKafkaConnectStart_proxyNotConfigured() {
    // given: no proxy keys in config
    Map<String, String> connectorConfig = createConnectorConfig();
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then
    JsonNode dataNode =
        this.mockTelemetryClient.getSentTelemetryData().get(0).getMessage().get("data");
    assertFalse(dataNode.get("snowflake.https.proxy.configured").asBoolean());
  }

  @Test
  public void testReportKafkaConnectStart_blankProxyHostTreatedAsNotConfigured() {
    // given: blank host is semantically absent
    Map<String, String> connectorConfig = createConnectorConfig();
    connectorConfig.put(KafkaConnectorConfigParams.SNOWFLAKE_HTTPS_PROXY_HOST, "   ");
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStart(System.currentTimeMillis(), connectorConfig);

    // then
    JsonNode dataNode =
        this.mockTelemetryClient.getSentTelemetryData().get(0).getMessage().get("data");
    assertFalse(dataNode.get("snowflake.https.proxy.configured").asBoolean());
  }

  @ParameterizedTest
  @EnumSource(value = IngestionMethodConfig.class)
  public void testReportKafkaConnectStop(IngestionMethodConfig ingestionMethodConfig) {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // when
    snowflakeTelemetryService.reportKafkaConnectStop(System.currentTimeMillis());

    // then
    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());

    JsonNode allNode = sentData.get(0).getMessage();
    assertEquals(
        SnowflakeTelemetryService.TelemetryType.KAFKA_STOP.toString(),
        allNode.get("type").asText());
    assertEquals("kafka_connector", allNode.get("source").asText());
    assertEquals(Utils.VERSION, allNode.get("version").asText());

    JsonNode dataNode = allNode.get("data");
    assertNotNull(dataNode);
    assertTrue(dataNode.has(INGESTION_METHOD));
    assertEquals(dataNode.get(INGESTION_METHOD).asInt(), ingestionMethodConfig.ordinal());
    assertTrue(
        dataNode.get(TelemetryConstants.START_TIME).asLong() <= System.currentTimeMillis()
            && dataNode.get(TelemetryConstants.START_TIME).asLong() >= this.startTime);
  }

  @ParameterizedTest
  @EnumSource(value = IngestionMethodConfig.class)
  public void testReportKafkaConnectFatalError(IngestionMethodConfig ingestionMethodConfig) {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);
    String expectedException =
        SnowflakeErrors.ERROR_0003.getException("test exception").getMessage();

    // when
    snowflakeTelemetryService.reportKafkaConnectFatalError(expectedException);

    // validate data sent
    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());

    JsonNode allNode = sentData.get(0).getMessage();
    assertEquals(
        SnowflakeTelemetryService.TelemetryType.KAFKA_FATAL_ERROR.toString(),
        allNode.get("type").asText());
    assertEquals("kafka_connector", allNode.get("source").asText());
    assertEquals(Utils.VERSION, allNode.get("version").asText());

    JsonNode dataNode = allNode.get("data");
    assertNotNull(dataNode);
    assertTrue(dataNode.has(INGESTION_METHOD));
    assertEquals(dataNode.get(INGESTION_METHOD).asInt(), ingestionMethodConfig.ordinal());
    assertTrue(
        dataNode.get(TelemetryConstants.UNIX_TIME).asLong() <= System.currentTimeMillis()
            && dataNode.get(TelemetryConstants.UNIX_TIME).asLong() >= this.startTime);
    assertEquals(dataNode.get(TelemetryConstants.ERROR_DETAIL).asText(), expectedException);
  }

  @Test
  public void testReportKafkaConnectFatalErrorWithChannelContext() {
    Map<String, String> connectorConfig = createConnectorConfig();
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    snowflakeTelemetryService.reportKafkaConnectFatalError(
        "test error", "myChannel", "myTable", "myPipe");

    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());

    JsonNode dataNode = sentData.get(0).getMessage().get("data");
    assertEquals("test error", dataNode.get(TelemetryConstants.ERROR_DETAIL).asText());
    assertEquals(
        "myChannel", dataNode.get(TelemetryConstants.TOPIC_PARTITION_CHANNEL_NAME).asText());
    assertEquals("myTable", dataNode.get(TelemetryConstants.TABLE_NAME).asText());
    assertEquals("myPipe", dataNode.get(TelemetryConstants.PIPE_NAME).asText());
  }

  @ParameterizedTest
  @EnumSource(value = IngestionMethodConfig.class)
  public void testReportKafkaPartitionUsage(IngestionMethodConfig ingestionMethodConfig) {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    // expected values
    final String expectedTableName = "tableName";
    final String expectedConnectorName = "connectorName";
    final String expectedTpChannelName = "channelName";
    final long expectedTpChannelCreationTime = 1234;
    final long expectedProcessedOffset = 1;
    final long expectedOffsetPersistedInSnowflake = 4;
    final long expectedLatestConsumerOffset = 5;

    SnowflakeTelemetryBasicInfo partitionUsage;

    SnowflakeTelemetryChannelStatus channelStatus =
        new SnowflakeTelemetryChannelStatus(
            expectedTableName,
            expectedConnectorName,
            expectedTpChannelName,
            expectedTpChannelCreationTime,
            Optional.empty(),
            new AtomicLong(expectedOffsetPersistedInSnowflake),
            new AtomicLong(expectedProcessedOffset),
            new AtomicLong(expectedLatestConsumerOffset),
            new AtomicLong(0),
            new AtomicLong(0));

    channelStatus.incErrorToleratedCount();
    channelStatus.incErrorToleratedCount();
    channelStatus.incErrorToleratedCount();
    channelStatus.updateFromChannelStatus(
        new ChannelStatus(
            "testDb",
            "testSchema",
            "testPipe",
            expectedTpChannelName,
            "SUCCESS",
            "0",
            Instant.now(),
            100,
            105,
            2,
            "42",
            "some error",
            Instant.parse("2026-03-24T00:00:00Z"),
            Duration.ofMillis(45),
            Instant.now()));

    // Recovery count works without JMX
    channelStatus.incRecoveryCount();
    channelStatus.incRecoveryCount();

    // Evolve-schema outcome counts, distinct so a swapped field fails
    for (int i = 0; i < 4; i++) {
      channelStatus.incEvolveSchemaCallCount();
    }
    for (int i = 0; i < 3; i++) {
      channelStatus.incEvolveSchemaRejectedCount();
    }
    channelStatus.incEvolveSchemaRedeliveredCount();
    channelStatus.incEvolveSchemaRedeliveredCount();
    channelStatus.incEvolveSchemaNotEnabledCount();

    partitionUsage = channelStatus;

    // when
    snowflakeTelemetryService.reportKafkaPartitionUsage(partitionUsage, false);

    // then
    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());

    JsonNode allNode = sentData.get(0).getMessage();
    assertEquals("kafka_connector", allNode.get("source").asText());
    assertEquals(Utils.VERSION, allNode.get("version").asText());

    JsonNode dataNode = allNode.get("data");
    assertNotNull(dataNode);
    assertTrue(dataNode.has(INGESTION_METHOD));
    assertEquals(dataNode.get(INGESTION_METHOD).asInt(), ingestionMethodConfig.ordinal());
    assertEquals(
        expectedProcessedOffset, dataNode.get(TelemetryConstants.PROCESSED_OFFSET).asLong());
    assertEquals(expectedTableName, dataNode.get(TelemetryConstants.TABLE_NAME).asText());

    assertEquals(
        expectedTpChannelCreationTime,
        dataNode.get(TelemetryConstants.TOPIC_PARTITION_CHANNEL_CREATION_TIME).asLong());
    assertTrue(
        dataNode.get(TelemetryConstants.TOPIC_PARTITION_CHANNEL_CLOSE_TIME).asLong()
                <= System.currentTimeMillis()
            && dataNode.get(TelemetryConstants.TOPIC_PARTITION_CHANNEL_CLOSE_TIME).asLong()
                >= this.startTime);
    assertEquals(
        SnowflakeTelemetryService.TelemetryType.KAFKA_CHANNEL_USAGE.toString(),
        allNode.get("type").asText());
    assertEquals(
        expectedLatestConsumerOffset,
        dataNode.get(TelemetryConstants.LATEST_CONSUMER_OFFSET).asLong());
    assertEquals(
        expectedOffsetPersistedInSnowflake,
        dataNode.get(TelemetryConstants.OFFSET_PERSISTED_IN_SNOWFLAKE).asLong());
    assertEquals(
        expectedTpChannelName,
        dataNode.get(TelemetryConstants.TOPIC_PARTITION_CHANNEL_NAME).asText());
    assertEquals(expectedConnectorName, dataNode.get(TelemetryConstants.CONNECTOR_NAME).asText());

    // Error-tolerated count
    assertEquals(3, dataNode.get(TelemetryConstants.ERROR_TOLERATED_COUNT).asLong());

    // Channel recovery count (works without JMX)
    assertEquals(2, dataNode.get(TelemetryConstants.CHANNEL_RECOVERY_COUNT).asLong());

    // Validation disabled flag
    assertFalse(dataNode.get(TelemetryConstants.VALIDATION_DISABLED).asBoolean());

    // SDK ChannelStatus fields
    assertEquals(100, dataNode.get(TelemetryConstants.ROWS_INSERTED_COUNT).asLong());
    assertEquals(105, dataNode.get(TelemetryConstants.ROWS_PARSED_COUNT).asLong());
    assertEquals(2, dataNode.get(TelemetryConstants.ROWS_ERROR_COUNT).asLong());
    assertEquals(45, dataNode.get(TelemetryConstants.SERVER_AVG_PROCESSING_LATENCY_MS).asLong());

    // SDK ChannelStatus identity and error fields
    assertEquals("testDb", dataNode.get(TelemetryConstants.DATABASE_NAME).asText());
    assertEquals("testSchema", dataNode.get(TelemetryConstants.SCHEMA_NAME).asText());
    assertEquals("testPipe", dataNode.get(TelemetryConstants.PIPE_NAME).asText());
    assertEquals("SUCCESS", dataNode.get(TelemetryConstants.STATUS_CODE).asText());
    assertFalse(dataNode.has("last_error_message")); // omitted for privacy
    assertEquals(
        "2026-03-24T00:00:00Z", dataNode.get(TelemetryConstants.LAST_ERROR_TIMESTAMP).asText());
    assertEquals(
        "42", dataNode.get(TelemetryConstants.LAST_ERROR_OFFSET_TOKEN_UPPER_BOUND).asText());

    // Backpressure/fallback counts (0 since not incremented in this test)
    assertEquals(0, dataNode.get(TelemetryConstants.BACKPRESSURE_RETRY_COUNT).asLong());
    assertEquals(0, dataNode.get(TelemetryConstants.APPEND_ROW_FALLBACK_COUNT).asLong());

    // Schema evolution failure count
    assertEquals(0, dataNode.get(TelemetryConstants.SCHEMA_EVOLUTION_FAILURE_COUNT).asLong());

    // Evolve-schema outcome counts
    assertEquals(4, dataNode.get(TelemetryConstants.EVOLVE_SCHEMA_CALL_COUNT).asLong());
    assertEquals(3, dataNode.get(TelemetryConstants.EVOLVE_SCHEMA_REJECTED_COUNT).asLong());
    assertEquals(2, dataNode.get(TelemetryConstants.EVOLVE_SCHEMA_REDELIVERED_COUNT).asLong());
    assertEquals(1, dataNode.get(TelemetryConstants.EVOLVE_SCHEMA_NOT_ENABLED_COUNT).asLong());
  }

  @ParameterizedTest
  @EnumSource(value = IngestionMethodConfig.class)
  public void testReportKafkaPartitionStart(IngestionMethodConfig ingestionMethodConfig) {
    // given
    Map<String, String> connectorConfig = createConnectorConfig();
    SnowflakeTelemetryService snowflakeTelemetryService =
        createSnowflakeTelemetryService(connectorConfig);

    SnowflakeTelemetryBasicInfo partitionCreation;
    final String expectedTableName = "tableName";
    final String expectedChannelName = "channelName";
    final long expectedChannelCreationTime = 1234;

    SnowflakeTelemetryChannelCreation channelCreation =
        new SnowflakeTelemetryChannelCreation(
            expectedTableName, expectedChannelName, expectedChannelCreationTime);
    channelCreation.setReuseTable(true);

    partitionCreation = channelCreation;

    // when
    snowflakeTelemetryService.reportKafkaPartitionStart(partitionCreation);

    // then
    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());

    JsonNode allNode = sentData.get(0).getMessage();
    assertEquals("kafka_connector", allNode.get("source").asText());
    assertEquals(Utils.VERSION, allNode.get("version").asText());

    JsonNode dataNode = allNode.get("data");
    assertNotNull(dataNode);
    assertTrue(dataNode.has(INGESTION_METHOD));
    assertEquals(dataNode.get(INGESTION_METHOD).asInt(), ingestionMethodConfig.ordinal());
    assertEquals(expectedTableName, dataNode.get(TelemetryConstants.TABLE_NAME).asText());
    assertEquals(
        expectedChannelCreationTime,
        dataNode.get(TelemetryConstants.TOPIC_PARTITION_CHANNEL_CREATION_TIME).asLong());
    assertEquals(
        SnowflakeTelemetryService.TelemetryType.KAFKA_CHANNEL_START.toString(),
        allNode.get("type").asText());
    assertEquals(
        expectedChannelName,
        dataNode.get(TelemetryConstants.TOPIC_PARTITION_CHANNEL_NAME).asText());
  }

  private Map<String, String> createConnectorConfig() {
    return TestUtils.getConnectorConfigurationForStreaming(false);
  }

  private SnowflakeTelemetryService createSnowflakeTelemetryService(
      Map<String, String> connectorConfig) {
    SnowflakeTelemetryService snowflakeTelemetryService;

    snowflakeTelemetryService = new SnowflakeTelemetryService(mockTelemetryClient);
    ConnectorConfigTools.setDefaultValues(connectorConfig);

    snowflakeTelemetryService.setAppName("TEST_APP");
    snowflakeTelemetryService.setTaskID("1");

    return snowflakeTelemetryService;
  }

  private String sentTelemetryDataField(String field) {
    LinkedList<TelemetryData> sentData = this.mockTelemetryClient.getSentTelemetryData();
    assertEquals(1, sentData.size());
    JsonNode allNode = sentData.get(0).getMessage();
    return allNode.get("data").get(field).asText();
  }

  private void validateKeyAndValueConverter(JsonNode dataNode) {
    assertTrue(dataNode.has(KEY_CONVERTER));
    assertTrue(dataNode.get(KEY_CONVERTER).asText().equalsIgnoreCase(KAFKA_STRING_CONVERTER));

    assertTrue(dataNode.has(VALUE_CONVERTER));
    assertTrue(
        dataNode.get(VALUE_CONVERTER).asText().equalsIgnoreCase(KAFKA_CONFLUENT_AVRO_CONVERTER));
  }

  public static class MockTelemetryClient implements Telemetry {

    private final LinkedList<TelemetryData> telemetryDataList;

    private final LinkedList<TelemetryData> sentTelemetryData;

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    public MockTelemetryClient() {
      this.telemetryDataList = new LinkedList<>();
      this.sentTelemetryData = new LinkedList<>();
    }

    @Override
    public void addLogToBatch(TelemetryData telemetryData) {
      this.telemetryDataList.add(telemetryData);
    }

    @Override
    public void close() {
      this.telemetryDataList.clear();
      this.sentTelemetryData.clear();
    }

    @Override
    public Future<Boolean> sendBatchAsync() {
      return executor.submit(() -> true);
    }

    @Override
    public void postProcess(String s, String s1, int i, Throwable throwable) {}

    public LinkedList<TelemetryData> getSentTelemetryData() {
      this.sentTelemetryData.addAll(telemetryDataList);
      this.telemetryDataList.clear();
      return sentTelemetryData;
    }
  }
}
