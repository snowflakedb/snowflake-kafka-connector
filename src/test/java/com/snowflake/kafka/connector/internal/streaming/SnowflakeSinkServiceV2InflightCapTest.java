package com.snowflake.kafka.connector.internal.streaming;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.snowflake.kafka.connector.builder.SinkRecordBuilder;
import com.snowflake.kafka.connector.config.SinkTaskConfigTestBuilder;
import com.snowflake.kafka.connector.internal.SnowflakeConnectionService;
import com.snowflake.kafka.connector.internal.metrics.TaskMetrics;
import com.snowflake.kafka.connector.internal.streaming.channel.InflightUsage;
import com.snowflake.kafka.connector.internal.streaming.channel.TopicPartitionChannel;
import com.snowflake.kafka.connector.internal.streaming.v2.InflightUsageUnavailableException;
import com.snowflake.kafka.connector.internal.streaming.v2.service.BatchOffsetFetcher;
import com.snowflake.kafka.connector.internal.streaming.v2.service.PartitionChannelManager;
import com.snowflake.kafka.connector.internal.streaming.v2.service.ThreadPools;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;

/**
 * The task inflight caps: when the summed inflight usage reaches a cap after a batch, the task
 * pauses its partitions through Kafka Connect, re-checks on every put while paused, and resumes
 * once the usage is under both caps. No offset is ever rewound for a cap.
 */
class SnowflakeSinkServiceV2InflightCapTest {

  private static final String CONNECTOR_NAME = "test_connector";
  private static final String TOPIC = "test_topic";
  private static final long BYTES_PER_MEGABYTE = 1024L * 1024L;
  private static final InflightUsage AT_ROWS_CAP = new InflightUsage(50, 0);
  private static final InflightUsage UNDER_CAP = new InflightUsage(49, 0);

  private final TopicPartition tp0 = new TopicPartition(TOPIC, 0);
  private final TopicPartition tp1 = new TopicPartition(TOPIC, 1);

  private PartitionChannelManager channelManager;
  private InMemorySinkTaskContext context;
  private TaskMetrics taskMetrics;
  private MutableClock clock;
  private CapturingAppender logAppender;
  private TopicPartitionChannel channel0;
  private TopicPartitionChannel channel1;

  @BeforeEach
  void setUp() {
    logAppender = new CapturingAppender();
    Logger.getLogger(SnowflakeSinkServiceV2.class).addAppender(logAppender);
    clock = new MutableClock(Instant.now());
    taskMetrics = mock(TaskMetrics.class);
    context = new InMemorySinkTaskContext(new HashSet<>(Set.of(tp0, tp1)));
    channelManager = mock(PartitionChannelManager.class);
    when(channelManager.drainPendingOffsetResets(any())).thenReturn(Map.of());
    channel0 = mockChannel("ch_0");
    channel1 = mockChannel("ch_1");
    when(channelManager.getChannel(tp0)).thenReturn(Optional.of(channel0));
    when(channelManager.getChannel(tp1)).thenReturn(Optional.of(channel1));
    // A cached sum at every cap, so every cap decision is made on sumInflightUsage(), the read of
    // every channel. Tests of the cached sum override it.
    cachedSum(new InflightUsage(Long.MAX_VALUE, Long.MAX_VALUE));
    fullSum(InflightUsage.NONE);
  }

  @AfterEach
  void tearDown() {
    Logger.getLogger(SnowflakeSinkServiceV2.class).removeAppender(logAppender);
    ThreadPools.closeForTask(CONNECTOR_NAME);
  }

  // --- pause when over ---

  @Test
  void pausesEveryAssignedPartitionAfterTheBatchWhenUsageReachesRowCap() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    SinkRecord record = recordFor(0, 1000);

    service.insert(Collections.singletonList(record));

    verify(channel0).insertRecord(record);
    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
    assertEquals(List.of(Set.of(tp0, tp1)), context.pauseCalls());
    assertEquals(SnowflakeSinkServiceV2.INFLIGHT_PAUSED_POLL_TIMEOUT_MS, context.timeout());
    assertEquals(100, context.timeout());
    verify(taskMetrics).incInflightCapPauseCount();
    assertTrue(context.resumeCalls().isEmpty());
  }

  @ParameterizedTest
  @MethodSource("usagesAtEitherCap")
  void pausesWhenEitherCapIsReached(InflightUsage usage) {
    SnowflakeSinkServiceV2 service = service(50, 2);
    fullSum(usage);

    service.insert(Collections.singletonList(recordFor(0, 1000)));

    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
  }

  static Stream<Arguments> usagesAtEitherCap() {
    return Stream.of(
        Arguments.of(new InflightUsage(50, 0)),
        Arguments.of(new InflightUsage(0, 2L * BYTES_PER_MEGABYTE)));
  }

  @Test
  void appendsTheWholeBatchBeforeCheckingAndPausing() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    List<Set<TopicPartition>> pausedAtInsert = new ArrayList<>();
    when(channel0.insertRecord(any()))
        .thenAnswer(
            invocation -> {
              pausedAtInsert.add(new HashSet<>(context.pausedPartitions()));
              return true;
            });

    service.insert(List.of(recordFor(0, 1000), recordFor(0, 1001), recordFor(0, 1002)));

    assertEquals(List.of(Set.of(), Set.of(), Set.of()), pausedAtInsert);
    InOrder order = inOrder(channel0, channelManager);
    order.verify(channel0, times(3)).insertRecord(any());
    order.verify(channelManager).sumInflightUsageReadingAppended(Set.of(tp0));
    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
  }

  @Test
  void doesNotPauseWhenTheCachedSumIsUnderBothCaps() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    cachedSum(UNDER_CAP);

    service.insert(List.of(recordFor(0, 1000), recordFor(1, 2000)));

    verify(channelManager).sumInflightUsageReadingAppended(Set.of(tp0, tp1));
    verify(channelManager, never()).sumInflightUsage();
    assertTrue(context.pauseCalls().isEmpty());
    assertEquals(-1, context.timeout());
    verify(taskMetrics, never()).incInflightCapPauseCount();
  }

  @Test
  void rereadsEveryChannelWhenTheCachedSumIsStaleHighAndDoesNotPause() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    // A channel Snowflake has acknowledged since its last read still counts in the cached sum.
    cachedSum(AT_ROWS_CAP);
    fullSum(new InflightUsage(10, 0));

    service.insert(Collections.singletonList(recordFor(0, 1000)));

    verify(channelManager).sumInflightUsage();
    assertTrue(context.pauseCalls().isEmpty());
    assertEquals(-1, context.timeout());
  }

  @Test
  void neverRewindsAnOffsetForTheCap() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);

    service.insert(List.of(recordFor(0, 1000), recordFor(1, 2000)));
    service.insert(Collections.emptyList());
    fullSum(InflightUsage.NONE);
    service.insert(Collections.emptyList());

    assertFalse(context.hasOffsets());
    verify(channel0).insertRecord(any());
    verify(channel1).insertRecord(any());
  }

  // --- empty puts while paused ---

  @Test
  void emptyPutWhilePausedReadsEveryChannelAndStaysPausedWhileOver() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));
    clearInvocations(channelManager);
    context.timeout(-1); // Kafka Connect forgets the timeout when it polls.

    service.insert(Collections.emptyList());
    context.timeout(-1);
    service.insert(Collections.emptyList());

    verify(channelManager, times(2)).sumInflightUsage();
    verify(channelManager, never()).sumInflightUsageReadingAppended(any());
    assertEquals(1, context.pauseCalls().size());
    assertTrue(context.resumeCalls().isEmpty());
    assertEquals(100, context.timeout());
    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
    verify(taskMetrics, times(1)).incInflightCapPauseCount();
  }

  @Test
  void emptyPutResumesThePausedPartitionsOnceUsageIsUnderBothCaps() {
    SnowflakeSinkServiceV2 service = service(50, 2);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));
    context.timeout(-1);
    fullSum(new InflightUsage(49, 2L * BYTES_PER_MEGABYTE - 1));

    service.insert(Collections.emptyList());

    assertEquals(List.of(Set.of(tp0, tp1)), context.resumeCalls());
    assertTrue(context.pausedPartitions().isEmpty());
    assertEquals(-1, context.timeout());
    clearInvocations(channelManager);

    // Resumed: an empty put reads nothing and does not resume again.
    service.insert(Collections.emptyList());

    verify(channelManager, never()).sumInflightUsage();
    verify(channelManager, never()).sumInflightUsageReadingAppended(any());
    assertEquals(1, context.resumeCalls().size());
  }

  @Test
  void resumedTaskPausesAgainWhenTheNextBatchReachesTheCapAgain() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));
    fullSum(InflightUsage.NONE);
    service.insert(Collections.emptyList());
    assertTrue(context.pausedPartitions().isEmpty());
    fullSum(AT_ROWS_CAP);

    service.insert(Collections.singletonList(recordFor(0, 1001)));

    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
    assertEquals(List.of(Set.of(tp0, tp1), Set.of(tp0, tp1)), context.pauseCalls());
    verify(taskMetrics, times(2)).incInflightCapPauseCount();
  }

  @Test
  void emptyPutWhenNotPausedReadsNothing() {
    SnowflakeSinkServiceV2 service = service(50, 0);

    service.insert(Collections.emptyList());

    verify(channelManager, never()).sumInflightUsage();
    verify(channelManager, never()).sumInflightUsageReadingAppended(any());
    assertTrue(context.pauseCalls().isEmpty());
    assertEquals(-1, context.timeout());
  }

  @Test
  void resumesOnlyThePartitionsItPausedAndLeavesOthersPaused() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));
    // A partition someone else paused, assigned after this task paused its own.
    TopicPartition tp2 = new TopicPartition(TOPIC, 2);
    context.setAssignment(new HashSet<>(Set.of(tp0, tp1, tp2)));
    context.pause(tp2);
    fullSum(InflightUsage.NONE);

    service.insert(Collections.emptyList());

    assertEquals(List.of(Set.of(tp0, tp1)), context.resumeCalls());
    assertEquals(Set.of(tp2), context.pausedPartitions());
  }

  @Test
  void aBatchDeliveredWhilePausedIsAppendedAndPausesPartitionsNotPausedYet() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));
    TopicPartition tp2 = new TopicPartition(TOPIC, 2);
    context.setAssignment(new HashSet<>(Set.of(tp0, tp1, tp2)));

    service.insert(Collections.singletonList(recordFor(0, 1001)));

    verify(channel0, times(2)).insertRecord(any());
    assertEquals(List.of(Set.of(tp0, tp1), Set.of(tp2)), context.pauseCalls());
    assertEquals(Set.of(tp0, tp1, tp2), context.pausedPartitions());
  }

  // --- rebalance ---

  @Test
  void openWhilePausedPausesTheNewPartitionsAndAsksForAShortPoll() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));
    TopicPartition tp2 = new TopicPartition(TOPIC, 2);
    context.setAssignment(new HashSet<>(Set.of(tp0, tp1, tp2)));
    context.timeout(-1);

    service.startPartitions(List.of(tp2));

    assertEquals(List.of(Set.of(tp0, tp1), Set.of(tp2)), context.pauseCalls());
    assertEquals(Set.of(tp0, tp1, tp2), context.pausedPartitions());
    assertEquals(100, context.timeout());
    fullSum(InflightUsage.NONE);
    service.insert(Collections.emptyList());
    assertEquals(List.of(Set.of(tp0, tp1, tp2)), context.resumeCalls());
  }

  @Test
  void openWhileNotPausedPausesNothing() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    TopicPartition tp2 = new TopicPartition(TOPIC, 2);
    context.setAssignment(new HashSet<>(Set.of(tp0, tp1, tp2)));

    service.startPartitions(List.of(tp2));

    assertTrue(context.pauseCalls().isEmpty());
    assertEquals(-1, context.timeout());
  }

  @Test
  void closeWhilePausedResumesAndForgetsOnlyTheRevokedPartitionsItPaused() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));

    // Kafka Connect revokes tp0 while it is still assigned, and keeps tp1.
    service.close(List.of(tp0));

    assertEquals(List.of(Set.of(tp0)), context.resumeCalls());
    assertEquals(Set.of(tp1), context.pausedPartitions());
    context.setAssignment(new HashSet<>(Set.of(tp1)));
    fullSum(InflightUsage.NONE);

    service.insert(Collections.emptyList());

    // Only tp1 is left to resume. tp0 was resumed once, at close.
    assertEquals(List.of(Set.of(tp0), Set.of(tp1)), context.resumeCalls());
    assertTrue(context.pausedPartitions().isEmpty());
  }

  @Test
  void closeOfPartitionsItNeverPausedResumesNothing() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    cachedSum(UNDER_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));

    service.close(List.of(tp0, tp1));

    assertTrue(context.resumeCalls().isEmpty());
  }

  @Test
  void closeOfAPartitionThatIsNoLongerAssignedDoesNotResumeIt() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));
    context.setAssignment(new HashSet<>(Set.of(tp1)));

    service.close(List.of(tp0));

    assertTrue(context.resumeCalls().isEmpty());
    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
  }

  @Test
  void anEagerRebalanceThatAssignsThePartitionsAgainLeavesThemFlowing() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));

    // Eager: everything is revoked and the same partitions come back.
    service.close(List.of(tp0, tp1));
    service.startPartitions(List.of(tp0, tp1));

    // Kafka Connect would re-pause the partitions it still remembers as paused. None are.
    assertTrue(context.pausedPartitions().isEmpty());
    assertEquals(1, context.pauseCalls().size());
    clearInvocations(channelManager);
    service.insert(Collections.emptyList());
    verify(channelManager, never()).sumInflightUsage();
    assertEquals(1, context.resumeCalls().size());
  }

  @Test
  void closeAllForgetsThePausedPartitionsWithoutResuming() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 1000)));

    service.closeAll();
    clearInvocations(channelManager);
    service.insert(Collections.emptyList());

    verify(channelManager, never()).sumInflightUsage();
    assertTrue(context.resumeCalls().isEmpty());
  }

  // --- unreadable usage ---

  @Test
  void unreadableUsagePausesAndStaysPausedUntilReadableAndUnderTheCaps() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    InflightUsageUnavailableException failure =
        new InflightUsageUnavailableException("ffi", new RuntimeException("x"));
    when(channelManager.sumInflightUsage()).thenThrow(failure);

    service.insert(Collections.singletonList(recordFor(0, 1000)));
    context.timeout(-1);
    service.insert(Collections.emptyList());

    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
    assertEquals(100, context.timeout());
    verify(taskMetrics, times(1)).incInflightCapPauseCount();
    assertEquals(1, logAppender.count(Level.ERROR, "Task inflight usage unavailable"));
    assertEquals(0, logAppender.count(Level.WARN, "Task inflight cap reached"));

    fullSum(InflightUsage.NONE);
    service.insert(Collections.emptyList());

    assertTrue(context.pausedPartitions().isEmpty());
  }

  @Test
  void aFailedCachedReadPausesTheTask() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    when(channelManager.sumInflightUsageReadingAppended(any()))
        .thenThrow(new InflightUsageUnavailableException("ffi", new RuntimeException("x")));

    service.insert(Collections.singletonList(recordFor(0, 1000)));

    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
  }

  @Test
  void failsTheTaskWhenUsageStaysUnavailableLongerThanTheLimit() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    InflightUsageUnavailableException failure =
        new InflightUsageUnavailableException("ffi", new RuntimeException("x"));
    when(channelManager.sumInflightUsage()).thenThrow(failure);
    Instant start = clock.instant();

    service.insert(Collections.singletonList(recordFor(0, 1000)));
    // Kafka Connect calls put with an empty batch every 100 ms while the task is paused.
    ConnectException thrown = null;
    for (int put = 0; put < 4000 && thrown == null; put++) {
      clock.advance(Duration.ofMillis(SnowflakeSinkServiceV2.INFLIGHT_PAUSED_POLL_TIMEOUT_MS));
      try {
        service.insert(Collections.emptyList());
      } catch (ConnectException e) {
        thrown = e;
      }
    }

    assertNotNull(thrown);
    assertSame(failure, thrown.getCause());
    assertTrue(thrown.getMessage().contains("5 minutes"), thrown.getMessage());
    Duration elapsed = Duration.between(start, clock.instant());
    assertTrue(
        elapsed.compareTo(SnowflakeSinkServiceV2.MAX_INFLIGHT_USAGE_UNAVAILABLE) > 0
            && elapsed.compareTo(
                    SnowflakeSinkServiceV2.MAX_INFLIGHT_USAGE_UNAVAILABLE.plusMillis(
                        SnowflakeSinkServiceV2.INFLIGHT_PAUSED_POLL_TIMEOUT_MS))
                <= 0,
        elapsed.toString());
    // One ERROR at the start of the run and at most one per minute after it.
    assertEquals(6, logAppender.count(Level.ERROR, "Task inflight usage unavailable"));
  }

  @Test
  void startsANewUnavailableStretchAfterAnIdleGap() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    when(channelManager.sumInflightUsage())
        .thenThrow(new InflightUsageUnavailableException("ffi", new RuntimeException("x")));

    service.insert(Collections.singletonList(recordFor(0, 1000)));
    // No put reads the usage for longer than the stretch gap.
    clock.advance(SnowflakeSinkServiceV2.MAX_INFLIGHT_USAGE_UNAVAILABLE.plusMinutes(1));
    service.insert(Collections.emptyList());

    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
  }

  @Test
  void restartsTheUnavailableWindowAfterAReadableCheck() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    InflightUsageUnavailableException failure =
        new InflightUsageUnavailableException("ffi", new RuntimeException("x"));
    Instant start = clock.instant();
    when(channelManager.sumInflightUsage())
        .thenAnswer(
            invocation -> {
              if (clock.instant().isAfter(start.plus(Duration.ofMinutes(3)))
                  && clock.instant().isBefore(start.plus(Duration.ofMinutes(5)))) {
                return AT_ROWS_CAP;
              }
              throw failure;
            });

    service.insert(Collections.singletonList(recordFor(0, 999)));
    clock.advance(Duration.ofMinutes(4));
    service.insert(Collections.emptyList());
    clock.advance(Duration.ofMinutes(4));

    // 8 minutes since the first failure, but under 5 minutes since the readable check.
    service.insert(Collections.emptyList());

    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
  }

  @Test
  void propagatesAFailureThatIsNotAnUnreadableValueAndPausesNothing() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    ConnectException missing = new ConnectException("sdk reader missing");
    when(channelManager.sumInflightUsage()).thenThrow(missing);

    assertSame(
        missing,
        assertThrows(
            ConnectException.class,
            () -> service.insert(Collections.singletonList(recordFor(0, 1000)))));

    assertTrue(context.pauseCalls().isEmpty());
  }

  // --- logging ---

  @Test
  void logsTheCapWarnAtMostOncePerLogIntervalWithThePartitionCount() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    for (int cycle = 0; cycle < 30; cycle++) {
      fullSum(AT_ROWS_CAP);
      service.insert(Collections.singletonList(recordFor(0, 1000 + cycle)));
      fullSum(InflightUsage.NONE);
      service.insert(Collections.emptyList());
    }
    assertEquals(
        1, logAppender.count(Level.WARN, "Task inflight cap reached, pausing 2 partitions"));
    assertEquals(1, logAppender.count(Level.WARN, "Task inflight cap reached"));

    clock.advance(SnowflakeSinkServiceV2.INFLIGHT_LOG_INTERVAL);
    fullSum(AT_ROWS_CAP);
    service.insert(Collections.singletonList(recordFor(0, 2000)));

    assertEquals(2, logAppender.count(Level.WARN, "Task inflight cap reached"));
    assertEquals(1, logAppender.count(Level.WARN, "Paused 30 times since the last report"));
  }

  // --- limits off and unrelated paths ---

  @Test
  void neverReadsPausesOrAsksForAPollTimeoutWhenBothCapsAreOff() {
    SnowflakeSinkServiceV2 service = service(0, 0);
    List<SinkRecord> records = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      records.add(recordFor(0, i));
    }

    service.insert(records);
    service.insert(Collections.emptyList());

    verify(channelManager, never()).sumInflightUsage();
    verify(channelManager, never()).sumInflightUsageReadingAppended(any());
    verify(channel0, times(100)).insertRecord(any());
    assertTrue(context.pauseCalls().isEmpty());
    assertTrue(context.resumeCalls().isEmpty());
    assertEquals(-1, context.timeout());
  }

  @Test
  void keepsTheSdkBackpressureRewindAndStillChecksTheCap() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    cachedSum(UNDER_CAP);
    service.backpressureUntil = clock.instant().plusSeconds(10);

    service.insert(Collections.singletonList(recordFor(0, 1000)));

    verify(channel0, never()).insertRecord(any());
    assertEquals(1000, context.offset(tp0));
    assertTrue(context.pauseCalls().isEmpty());
  }

  @Test
  void keepsRewindingToAPendingOffsetResetWhileThePartitionsArePaused() {
    SnowflakeSinkServiceV2 service = service(50, 0);
    fullSum(AT_ROWS_CAP);
    when(channelManager.drainPendingOffsetResets(any())).thenReturn(Map.of(tp0, 5L));

    service.insert(Collections.singletonList(recordFor(0, 1000)));

    // The reset is the connector's recovery rewind. The cap itself rewinds nothing.
    assertEquals(5, context.offset(tp0));
    verify(channel0, never()).insertRecord(any());
    assertEquals(Set.of(tp0, tp1), context.pausedPartitions());
  }

  // --- helpers ---

  private SnowflakeSinkServiceV2 service(long maxRows, long maxMegabytes) {
    SnowflakeConnectionService conn = mock(SnowflakeConnectionService.class);
    when(conn.isClosed()).thenReturn(false);
    when(conn.tableExist(TOPIC)).thenReturn(true);
    when(conn.pipeExist(TOPIC)).thenReturn(false);
    SnowflakeSinkServiceV2 service =
        new SnowflakeSinkServiceV2(
            conn,
            SinkTaskConfigTestBuilder.builder()
                .connectorName(CONNECTOR_NAME)
                .taskId("0")
                .maxTaskInflightRows(maxRows)
                .maxTaskInflightBytes(maxMegabytes * BYTES_PER_MEGABYTE)
                .build(),
            context,
            Optional.empty(),
            () -> mock(BatchOffsetFetcher.class),
            () -> channelManager,
            taskMetrics);
    service.clock = clock;
    return service;
  }

  private void cachedSum(InflightUsage usage) {
    doReturn(usage).when(channelManager).sumInflightUsageReadingAppended(any());
  }

  private void fullSum(InflightUsage usage) {
    doReturn(usage).when(channelManager).sumInflightUsage();
  }

  private static TopicPartitionChannel mockChannel(String channelName) {
    TopicPartitionChannel channel = mock(TopicPartitionChannel.class);
    when(channel.getChannelName()).thenReturn(channelName);
    when(channel.isInitializing()).thenReturn(false);
    when(channel.isChannelClosed()).thenReturn(false);
    when(channel.insertRecord(any())).thenReturn(true);
    return channel;
  }

  private static SinkRecord recordFor(int partition, long offset) {
    return SinkRecordBuilder.forTopicPartition(TOPIC, partition).withOffset(offset).build();
  }

  private static final class MutableClock extends Clock {
    private Instant now;

    MutableClock(Instant now) {
      this.now = now;
    }

    void advance(Duration duration) {
      now = now.plus(duration);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }

  private static final class CapturingAppender extends AppenderSkeleton {
    private final List<LoggingEvent> events = Collections.synchronizedList(new ArrayList<>());

    @Override
    protected void append(LoggingEvent event) {
      events.add(event);
    }

    @Override
    public void close() {}

    @Override
    public boolean requiresLayout() {
      return false;
    }

    long count(Level level, String fragment) {
      synchronized (events) {
        return events.stream()
            .filter(e -> e.getLevel().equals(level) && e.getRenderedMessage().contains(fragment))
            .count();
      }
    }
  }
}
