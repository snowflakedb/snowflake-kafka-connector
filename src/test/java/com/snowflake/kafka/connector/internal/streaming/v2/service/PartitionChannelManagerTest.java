package com.snowflake.kafka.connector.internal.streaming.v2.service;

import static com.snowflake.kafka.connector.internal.streaming.channel.TopicPartitionChannel.NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.kafka.connector.StaticTopicToTableResolver;
import com.snowflake.kafka.connector.config.AuthenticatorType;
import com.snowflake.kafka.connector.config.SinkTaskConfig;
import com.snowflake.kafka.connector.config.SinkTaskConfigTestBuilder;
import com.snowflake.kafka.connector.config.SnowflakeValidation;
import com.snowflake.kafka.connector.dlq.KafkaRecordErrorReporter;
import com.snowflake.kafka.connector.internal.SnowflakeConnectionService;
import com.snowflake.kafka.connector.internal.metrics.TaskMetrics;
import com.snowflake.kafka.connector.internal.streaming.StreamingClientProperties;
import com.snowflake.kafka.connector.internal.streaming.StreamingErrorHandler;
import com.snowflake.kafka.connector.internal.streaming.channel.InflightUsage;
import com.snowflake.kafka.connector.internal.streaming.channel.TopicPartitionChannel;
import com.snowflake.kafka.connector.internal.streaming.v2.InflightUsageUnavailableException;
import com.snowflake.kafka.connector.internal.streaming.v2.SnowpipeStreamingPartitionChannel;
import com.snowflake.kafka.connector.internal.streaming.v2.client.StreamingClientPools;
import com.snowflake.kafka.connector.internal.streaming.v2.evolveschema.PipeSchemaEvolver;
import com.snowflake.kafka.connector.internal.telemetry.SnowflakeTelemetryService;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

class PartitionChannelManagerTest {

  private static final String CONNECTOR_NAME = "test_connector";
  private static final String TASK_ID = "0";
  private static final String TOPIC = "test_topic";

  private PartitionChannelManager manager;
  private Map<TopicPartition, TopicPartitionChannel> createdChannels;

  @BeforeEach
  void setUp() {
    createdChannels = new HashMap<>();

    PartitionChannelManager.PartitionChannelBuilder trackingBuilder =
        (topicPartition, tableName, channelName, pipeName, offsetSafeToCommit) -> {
          TopicPartitionChannel channel = mock(TopicPartitionChannel.class);
          when(channel.getChannelName()).thenReturn(channelName);
          when(channel.getPipeName()).thenReturn(pipeName);
          when(channel.closeChannelAsync()).thenReturn(CompletableFuture.completedFuture(null));
          when(channel.waitForLastProcessedRecordCommitted())
              .thenReturn(CompletableFuture.completedFuture(null));
          createdChannels.put(topicPartition, channel);
          return channel;
        };

    manager = new PartitionChannelManager(testConfig(Collections.emptyMap()), trackingBuilder);
  }

  // --- makeChannelName ---

  @Test
  void makeChannelNameConcatenatesWithUnderscores() {
    assertEquals(
        "myConnector_myTopic_3",
        PartitionChannelManager.makeChannelName("myConnector", "myTopic", 3));
  }

  // --- startPartitions ---

  @Test
  void sumInflightUsageAddsRowsAndBytesOfEveryChannel() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition("other_topic", 1);
    startPartitions(tp0, tp1);
    when(createdChannels.get(tp0).getInflightUsage()).thenReturn(new InflightUsage(1, 10));
    when(createdChannels.get(tp1).getInflightUsage()).thenReturn(new InflightUsage(2, 25));

    assertEquals(new InflightUsage(3, 35), manager.sumInflightUsage());
  }

  @Test
  void sumInflightUsagePropagatesChannelReadFailure() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    startPartitions(tp0, tp1);
    InflightUsageUnavailableException failure =
        new InflightUsageUnavailableException("ffi", new RuntimeException("cause"));
    when(createdChannels.get(tp0).getInflightUsage()).thenReturn(new InflightUsage(1, 10));
    when(createdChannels.get(tp1).getInflightUsage()).thenThrow(failure);

    assertSame(
        failure, assertThrows(InflightUsageUnavailableException.class, manager::sumInflightUsage));
  }

  @Test
  void readingAppendedReadsOnlyAppendedChannelsAndCountsTheRestAtTheirLastRead() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    TopicPartition tp2 = new TopicPartition(TOPIC, 2);
    startPartitions(tp0, tp1, tp2);
    TopicPartitionChannel ch0 = createdChannels.get(tp0);
    TopicPartitionChannel ch1 = createdChannels.get(tp1);
    TopicPartitionChannel ch2 = createdChannels.get(tp2);
    when(ch0.getInflightUsage()).thenReturn(new InflightUsage(1, 10), new InflightUsage(4, 40));
    when(ch1.getInflightUsage()).thenReturn(new InflightUsage(2, 20));

    // tp2 was never read and never appended to: it counts as 0 and is not read.
    assertEquals(
        new InflightUsage(3, 30), manager.sumInflightUsageReadingAppended(Set.of(tp0, tp1)));
    // Only tp0 was appended to since: tp1 counts with its last read.
    assertEquals(new InflightUsage(6, 60), manager.sumInflightUsageReadingAppended(Set.of(tp0)));
    assertEquals(new InflightUsage(6, 60), manager.sumInflightUsageReadingAppended(Set.of()));

    verify(ch0, times(2)).getInflightUsage();
    verify(ch1, times(1)).getInflightUsage();
    verify(ch2, never()).getInflightUsage();
  }

  @Test
  void fullReadResetsTheLastReadsToCurrentUsage() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    startPartitions(tp0, tp1);
    when(createdChannels.get(tp0).getInflightUsage())
        .thenReturn(new InflightUsage(9, 90), new InflightUsage(1, 10));
    when(createdChannels.get(tp1).getInflightUsage()).thenReturn(new InflightUsage(2, 20));
    manager.sumInflightUsageReadingAppended(Set.of(tp0, tp1));

    // Acknowledgements lowered tp0. A full read sees it and later sums count it.
    assertEquals(new InflightUsage(3, 30), manager.sumInflightUsage());
    assertEquals(new InflightUsage(3, 30), manager.sumInflightUsageReadingAppended(Set.of()));
  }

  @Test
  void failedFullReadKeepsTheLastReads() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    startPartitions(tp0, tp1);
    InflightUsageUnavailableException failure =
        new InflightUsageUnavailableException("read", new IllegalStateException("cause"));
    when(createdChannels.get(tp0).getInflightUsage()).thenReturn(new InflightUsage(4, 40));
    when(createdChannels.get(tp1).getInflightUsage())
        .thenReturn(new InflightUsage(2, 20))
        .thenThrow(failure);
    manager.sumInflightUsageReadingAppended(Set.of(tp0, tp1));

    assertThrows(InflightUsageUnavailableException.class, manager::sumInflightUsage);

    // tp0 was read again by the failed full read, but the totals are still those of the last
    // successful read, not a partial sum.
    assertEquals(new InflightUsage(6, 60), manager.sumInflightUsageReadingAppended(Set.of()));
  }

  @Test
  void readingAppendedPropagatesReadFailureOfAnAppendedChannel() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    startPartitions(tp0);
    InflightUsageUnavailableException failure =
        new InflightUsageUnavailableException("read", new IllegalStateException("cause"));
    when(createdChannels.get(tp0).getInflightUsage()).thenThrow(failure);

    assertSame(
        failure,
        assertThrows(
            InflightUsageUnavailableException.class,
            () -> manager.sumInflightUsageReadingAppended(Set.of(tp0))));
  }

  @Test
  void readingAppendedIgnoresPartitionsWithoutAChannel() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    startPartitions(tp0);

    assertEquals(
        InflightUsage.NONE,
        manager.sumInflightUsageReadingAppended(Set.of(new TopicPartition(TOPIC, 9))));
    verify(createdChannels.get(tp0), never()).getInflightUsage();
  }

  @Test
  void closeAndCloseAllDropLastReadsFromTheSum() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    startPartitions(tp0, tp1);
    when(createdChannels.get(tp0).getInflightUsage()).thenReturn(new InflightUsage(5, 50));
    when(createdChannels.get(tp1).getInflightUsage()).thenReturn(new InflightUsage(1, 10));
    manager.sumInflightUsageReadingAppended(Set.of(tp0, tp1));

    manager.close(Collections.singletonList(tp0));
    assertEquals(new InflightUsage(1, 10), manager.sumInflightUsageReadingAppended(Set.of()));

    manager.closeAll();
    assertEquals(InflightUsage.NONE, manager.sumInflightUsageReadingAppended(Set.of()));
  }

  @Test
  void sumInflightUsageIsZeroWithNoChannels() {
    assertEquals(InflightUsage.NONE, manager.sumInflightUsage());
  }

  @Test
  void startPartitionsRegistersChannelsInMap() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    Map<String, String> tableToPipe = new HashMap<>();
    tableToPipe.put(TOPIC, "pipe_" + TOPIC);

    manager.startPartitions(Arrays.asList(tp0, tp1), tableToPipe);

    assertEquals(2, manager.getPartitionChannels().size());
    assertTrue(manager.getChannel(tp0).isPresent());
    assertTrue(manager.getChannel(tp1).isPresent());
  }

  @Test
  void startPartitionsForgetsTheSchemasEvolvedForThePipe() {
    PipeSchemaEvolver evolver = mock(PipeSchemaEvolver.class);
    PartitionChannelManager evolvingManager =
        new PartitionChannelManager(
            testConfig(Collections.emptyMap()),
            (topicPartition, tableName, channelName, pipeName, offsetSafeToCommit) -> {
              TopicPartitionChannel channel = mock(TopicPartitionChannel.class);
              when(channel.getChannelName()).thenReturn(channelName);
              return channel;
            },
            Optional.of(evolver));
    Map<String, String> tableToPipe = new HashMap<>();
    tableToPipe.put(TOPIC, "pipe_" + TOPIC);

    // A closed channel is restarted this way, after the table was checked or created again.
    evolvingManager.startPartitions(
        Collections.singletonList(new TopicPartition(TOPIC, 0)), tableToPipe);

    verify(evolver).forgetPipe("pipe_" + TOPIC);
  }

  @Test
  void startPartitionsPassesCorrectNamesToBuilder() {
    Map<String, String> capturedArgs = new HashMap<>();
    PartitionChannelManager.PartitionChannelBuilder capturingBuilder =
        (topicPartition, tableName, channelName, pipeName, offsetSafeToCommit) -> {
          capturedArgs.put("tableName", tableName);
          capturedArgs.put("channelName", channelName);
          capturedArgs.put("pipeName", pipeName);
          TopicPartitionChannel channel = mock(TopicPartitionChannel.class);
          when(channel.getChannelName()).thenReturn(channelName);
          return channel;
        };

    PartitionChannelManager capturingManager =
        new PartitionChannelManager(testConfig(Collections.emptyMap()), capturingBuilder);

    TopicPartition tp = new TopicPartition(TOPIC, 7);
    Map<String, String> tableToPipe = new HashMap<>();
    tableToPipe.put(TOPIC, "pipe_" + TOPIC);

    capturingManager.startPartitions(Collections.singletonList(tp), tableToPipe);

    String expectedChannelName = PartitionChannelManager.makeChannelName(CONNECTOR_NAME, TOPIC, 7);
    assertEquals(TOPIC, capturedArgs.get("tableName"));
    assertEquals(expectedChannelName, capturedArgs.get("channelName"));
    assertEquals("pipe_" + TOPIC, capturedArgs.get("pipeName"));
  }

  @Test
  void startPartitionsUsesTopicToTableMapForTableName() {
    Map<String, String> topicToTable = new HashMap<>();
    topicToTable.put("raw_topic", "mapped_table");

    Map<String, String> capturedArgs = new HashMap<>();
    PartitionChannelManager.PartitionChannelBuilder capturingBuilder =
        (topicPartition, tableName, channelName, pipeName, offsetSafeToCommit) -> {
          capturedArgs.put("tableName", tableName);
          capturedArgs.put("pipeName", pipeName);
          TopicPartitionChannel channel = mock(TopicPartitionChannel.class);
          when(channel.getChannelName()).thenReturn(channelName);
          return channel;
        };

    PartitionChannelManager managerWithMapping =
        new PartitionChannelManager(testConfig(topicToTable), capturingBuilder);

    TopicPartition tp = new TopicPartition("raw_topic", 0);
    Map<String, String> tableToPipe = new HashMap<>();
    tableToPipe.put("mapped_table", "pipe_mapped_table");

    managerWithMapping.startPartitions(Collections.singletonList(tp), tableToPipe);

    assertEquals("mapped_table", capturedArgs.get("tableName"));
    assertEquals("pipe_mapped_table", capturedArgs.get("pipeName"));
  }

  @Test
  void startPartitionsPassesNoSafeOffsetForNewPartition() {
    List<Long> capturedOffsets = new ArrayList<>();
    PartitionChannelManager capturingManager =
        new PartitionChannelManager(
            testConfig(Collections.emptyMap()), offsetCapturingBuilder(capturedOffsets, 17));

    capturingManager.startPartitions(
        Collections.singletonList(new TopicPartition(TOPIC, 0)),
        Collections.singletonMap(TOPIC, "pipe_" + TOPIC));

    assertEquals(List.of(NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE), capturedOffsets);
  }

  @Test
  void startPartitionsPassesReplacedChannelSafeOffsetToRebuiltChannel() {
    List<Long> capturedOffsets = new ArrayList<>();
    PartitionChannelManager capturingManager =
        new PartitionChannelManager(
            testConfig(Collections.emptyMap()), offsetCapturingBuilder(capturedOffsets, 17));
    TopicPartition tp = new TopicPartition(TOPIC, 0);
    Map<String, String> tableToPipe = Collections.singletonMap(TOPIC, "pipe_" + TOPIC);

    capturingManager.startPartitions(Collections.singletonList(tp), tableToPipe);
    capturingManager.startPartitions(Collections.singletonList(tp), tableToPipe);

    assertEquals(List.of(NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE, 17L), capturedOffsets);
  }

  @Test
  void startPartitionsAfterCloseDoesNotInheritSafeOffset() {
    List<Long> capturedOffsets = new ArrayList<>();
    PartitionChannelManager capturingManager =
        new PartitionChannelManager(
            testConfig(Collections.emptyMap()), offsetCapturingBuilder(capturedOffsets, 17));
    TopicPartition tp = new TopicPartition(TOPIC, 0);
    Map<String, String> tableToPipe = Collections.singletonMap(TOPIC, "pipe_" + TOPIC);

    capturingManager.startPartitions(Collections.singletonList(tp), tableToPipe);
    capturingManager.close(Collections.singletonList(tp));
    capturingManager.startPartitions(Collections.singletonList(tp), tableToPipe);

    assertEquals(
        List.of(NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE, NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE),
        capturedOffsets);
  }

  // --- getChannel ---

  @Test
  void getChannelByTopicPartitionReturnsChannel() {
    TopicPartition tp = new TopicPartition(TOPIC, 0);
    startSinglePartition(tp);

    Optional<TopicPartitionChannel> result = manager.getChannel(tp);

    assertTrue(result.isPresent());
    assertSame(createdChannels.get(tp), result.get());
  }

  @Test
  void getChannelByStringReturnsChannel() {
    TopicPartition tp = new TopicPartition(TOPIC, 0);
    startSinglePartition(tp);

    String channelName = PartitionChannelManager.makeChannelName(CONNECTOR_NAME, TOPIC, 0);
    Optional<TopicPartitionChannel> result = manager.getChannel(channelName);

    assertTrue(result.isPresent());
    assertSame(createdChannels.get(tp), result.get());
  }

  @Test
  void getChannelReturnsEmptyForUnknownPartition() {
    TopicPartition unknown = new TopicPartition("no_such_topic", 99);
    assertFalse(manager.getChannel(unknown).isPresent());
  }

  @Test
  void getChannelByStringReturnsEmptyForUnknownName() {
    assertFalse(manager.getChannel("nonexistent_channel").isPresent());
  }

  // --- close (subset) ---

  @Test
  void closeRemovesOnlyRequestedPartitions() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    TopicPartition tp2 = new TopicPartition(TOPIC, 2);
    startPartitions(tp0, tp1, tp2);

    manager.close(Collections.singletonList(tp1));

    assertFalse(manager.getChannel(tp1).isPresent());
    assertTrue(manager.getChannel(tp0).isPresent());
    assertTrue(manager.getChannel(tp2).isPresent());
    assertEquals(2, manager.getPartitionChannels().size());
  }

  @Test
  void closeCallsCloseChannelAsyncOnRequestedPartitions() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    startPartitions(tp0, tp1);

    manager.close(Collections.singletonList(tp0));

    verify(createdChannels.get(tp0)).closeChannelAsync();
    verify(createdChannels.get(tp1), never()).closeChannelAsync();
  }

  @Test
  void closeHandlesUnknownPartitionsGracefully() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    startSinglePartition(tp0);

    TopicPartition unknown = new TopicPartition("unknown", 99);
    manager.close(Arrays.asList(tp0, unknown));

    assertFalse(manager.getChannel(tp0).isPresent());
    assertEquals(0, manager.getPartitionChannels().size());
  }

  @Test
  void closeWithEmptyCollectionIsNoop() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    startSinglePartition(tp0);

    manager.close(Collections.emptyList());

    assertTrue(manager.getChannel(tp0).isPresent());
    assertEquals(1, manager.getPartitionChannels().size());
  }

  // --- closeAll ---

  @Test
  void closeAllClosesAllChannelsAndClearsMap() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    startPartitions(tp0, tp1);

    manager.closeAll();

    assertTrue(manager.getPartitionChannels().isEmpty());
    verify(createdChannels.get(tp0)).closeChannelAsync();
    verify(createdChannels.get(tp1)).closeChannelAsync();
  }

  @Test
  void closeAllOnEmptyManagerIsNoop() {
    manager.closeAll();
    assertTrue(manager.getPartitionChannels().isEmpty());
  }

  // --- waitForAllChannelsToCommitData ---

  @Test
  void waitForAllChannelsCallsFlushOnEveryChannel() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    startPartitions(tp0, tp1);

    manager.waitForAllChannelsToCommitData();

    verify(createdChannels.get(tp0)).waitForLastProcessedRecordCommitted();
    verify(createdChannels.get(tp1)).waitForLastProcessedRecordCommitted();
  }

  @Test
  void waitForAllChannelsOnEmptyManagerIsNoop() {
    manager.waitForAllChannelsToCommitData();
    assertTrue(manager.getPartitionChannels().isEmpty());
  }

  // --- drainPendingOffsetResets ---

  @Test
  void drainPendingOffsetResetsReturnsEmptyMapWhenNothingPending() {
    assertTrue(manager.drainPendingOffsetResets(Set.of()).isEmpty());
  }

  @Test
  void drainPendingOffsetResetsReturnsAndClearsPendingEntries() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);

    manager.submitPendingOffsetReset(tp0, 51L);
    manager.submitPendingOffsetReset(tp1, 101L);

    Map<TopicPartition, Long> drained = manager.drainPendingOffsetResets(Set.of(tp0, tp1));

    assertEquals(Map.of(tp0, 51L, tp1, 101L), drained);
    assertTrue(
        manager.drainPendingOffsetResets(Set.of(tp0, tp1)).isEmpty(),
        "Second drain should be empty");
  }

  @Test
  void drainPendingOffsetResetsLastWriteWinsForSamePartition() {
    TopicPartition tp = new TopicPartition(TOPIC, 0);

    manager.submitPendingOffsetReset(tp, 51L);
    manager.submitPendingOffsetReset(tp, 71L);

    Map<TopicPartition, Long> drained = manager.drainPendingOffsetResets(Set.of(tp));

    assertEquals(71L, drained.get(tp), "Later recovery offset should win");
    assertEquals(1, drained.size());
  }

  @Test
  void drainPendingOffsetResetsDropsResetsForUnassignedPartitions() {
    TopicPartition assigned = new TopicPartition(TOPIC, 0);
    TopicPartition revoked = new TopicPartition(TOPIC, 1);

    manager.submitPendingOffsetReset(assigned, 51L);
    manager.submitPendingOffsetReset(revoked, 101L);

    // The revoked partition is no longer in the task's assignment (a rebalance revoked it after the
    // reset was enqueued). Its stale reset must be dropped, not returned -- rewinding it would seek
    // a partition the consumer no longer owns -> IllegalStateException: No current assignment for
    // partition (SNOW-3647384).
    Map<TopicPartition, Long> drained = manager.drainPendingOffsetResets(Set.of(assigned));

    assertEquals(Map.of(assigned, 51L), drained);
    assertTrue(
        manager.drainPendingOffsetResets(Set.of(assigned, revoked)).isEmpty(),
        "Dropped reset must be removed from the pending map, not left for a later drain");
  }

  @Test
  void closeClearsPendingOffsetResetsForClosedPartitions() {
    TopicPartition tp0 = new TopicPartition(TOPIC, 0);
    TopicPartition tp1 = new TopicPartition(TOPIC, 1);
    startPartitions(tp0, tp1);

    manager.submitPendingOffsetReset(tp0, 51L);
    manager.submitPendingOffsetReset(tp1, 101L);

    manager.close(Collections.singletonList(tp0));

    Map<TopicPartition, Long> drained = manager.drainPendingOffsetResets(Set.of(tp0, tp1));
    assertFalse(drained.containsKey(tp0), "Closed partition should not appear in drain");
    assertEquals(101L, drained.get(tp1));
  }

  // --- schema evolution permission check (buildChannel) ---

  @Test
  void clientSideValidationUnderSpcsChecksSchemaEvolutionWithSessionRole() {
    SnowflakeConnectionService conn = buildChannelWithRealBuilder(AuthenticatorType.SPCS, "X");

    verify(conn).shouldEvolveSchema(eq(TOPIC), isNull());
    verify(conn, never()).shouldEvolveSchema(anyString(), eq("X"));
  }

  @Test
  void clientSideValidationUnderJwtChecksSchemaEvolutionWithConfiguredRole() {
    SnowflakeConnectionService conn =
        buildChannelWithRealBuilder(AuthenticatorType.SNOWFLAKE_JWT, "X");

    verify(conn).shouldEvolveSchema(TOPIC, "X");
  }

  // --- helpers ---

  /**
   * Starts one partition through the production {@code buildChannel} path with CLIENT_SIDE
   * validation, stubbing out streaming-client creation and the channel itself, and returns the
   * mocked connection so callers can verify the schema-evolution permission check.
   */
  private static SnowflakeConnectionService buildChannelWithRealBuilder(
      AuthenticatorType authenticator, String role) {
    SinkTaskConfig config =
        SinkTaskConfigTestBuilder.builder()
            .connectorName(CONNECTOR_NAME)
            .taskId(TASK_ID)
            .topicToTableResolver(new StaticTopicToTableResolver(Collections.emptyMap()))
            .enableSanitization(false)
            .validation(SnowflakeValidation.CLIENT_SIDE)
            .authenticator(authenticator)
            .snowflakeRole(role)
            .build();
    SnowflakeConnectionService conn = mock(SnowflakeConnectionService.class);
    SnowflakeStreamingIngestClient client = mock(SnowflakeStreamingIngestClient.class);

    // buildChannel needs this connector's open-channel pool; register our own rather than rely on
    // one leaked by another test class.
    ThreadPools.registerTask(CONNECTOR_NAME, config);
    try (MockedStatic<StreamingClientProperties> properties =
            mockStatic(StreamingClientProperties.class);
        MockedStatic<StreamingClientPools> pools = mockStatic(StreamingClientPools.class);
        MockedConstruction<StreamingErrorHandler> errorHandlers =
            mockConstruction(StreamingErrorHandler.class);
        MockedConstruction<SnowpipeStreamingPartitionChannel> channels =
            mockConstruction(SnowpipeStreamingPartitionChannel.class)) {
      properties
          .when(() -> StreamingClientProperties.from(any()))
          .thenReturn(mock(StreamingClientProperties.class));
      pools
          .when(
              () ->
                  StreamingClientPools.getClientAsync(
                      anyString(), anyString(), anyString(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(client));
      pools
          .when(
              () ->
                  StreamingClientPools.getClient(
                      anyString(), anyString(), anyString(), any(), any(), any()))
          .thenReturn(client);

      PartitionChannelManager realManager =
          new PartitionChannelManager(
              mock(SnowflakeTelemetryService.class),
              config,
              mock(KafkaRecordErrorReporter.class),
              mock(SinkTaskContext.class),
              Optional.empty(),
              mock(TaskMetrics.class),
              conn);
      realManager.startPartitions(
          Collections.singletonList(new TopicPartition(TOPIC, 0)),
          Collections.singletonMap(TOPIC, "pipe_" + TOPIC));
      // Proves buildChannel ran past the schema-evolution check to channel construction.
      assertEquals(1, channels.constructed().size());
    } finally {
      ThreadPools.closeForTask(CONNECTOR_NAME);
    }
    return conn;
  }

  /**
   * Records the safe offset each build receives and returns channels that report {@code
   * channelSafeOffset} as their own.
   */
  private static PartitionChannelManager.PartitionChannelBuilder offsetCapturingBuilder(
      List<Long> capturedOffsets, long channelSafeOffset) {
    return (topicPartition, tableName, channelName, pipeName, offsetSafeToCommit) -> {
      capturedOffsets.add(offsetSafeToCommit);
      TopicPartitionChannel channel = mock(TopicPartitionChannel.class);
      when(channel.getChannelName()).thenReturn(channelName);
      when(channel.getOffsetSafeToCommitWithoutStatus()).thenReturn(channelSafeOffset);
      when(channel.closeChannelAsync()).thenReturn(CompletableFuture.completedFuture(null));
      return channel;
    };
  }

  private void startSinglePartition(TopicPartition topicPartition) {
    startPartitions(topicPartition);
  }

  private void startPartitions(TopicPartition... partitions) {
    Map<String, String> tableToPipe = new HashMap<>();
    for (TopicPartition topicPartition : partitions) {
      String tableName = topicPartition.topic();
      tableToPipe.putIfAbsent(tableName, "pipe_" + tableName);
    }
    manager.startPartitions(Arrays.asList(partitions), tableToPipe);
  }

  private static SinkTaskConfig testConfig(Map<String, String> topicToTableMap) {
    return SinkTaskConfigTestBuilder.builder()
        .connectorName(CONNECTOR_NAME)
        .taskId(TASK_ID)
        .topicToTableResolver(new StaticTopicToTableResolver(topicToTableMap))
        .enableSanitization(false)
        .build();
  }
}
