package com.snowflake.kafka.connector.internal.streaming.v2.service;

import static com.snowflake.kafka.connector.internal.streaming.channel.TopicPartitionChannel.NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE;

import com.google.common.annotations.VisibleForTesting;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.kafka.connector.Utils;
import com.snowflake.kafka.connector.config.SinkTaskConfig;
import com.snowflake.kafka.connector.config.SnowflakeValidation;
import com.snowflake.kafka.connector.dlq.KafkaRecordErrorReporter;
import com.snowflake.kafka.connector.internal.KCLogger;
import com.snowflake.kafka.connector.internal.SnowflakeConnectionService;
import com.snowflake.kafka.connector.internal.metrics.MetricsJmxReporter;
import com.snowflake.kafka.connector.internal.metrics.TaskMetrics;
import com.snowflake.kafka.connector.internal.streaming.StreamingClientProperties;
import com.snowflake.kafka.connector.internal.streaming.StreamingErrorHandler;
import com.snowflake.kafka.connector.internal.streaming.channel.InflightUsage;
import com.snowflake.kafka.connector.internal.streaming.channel.TopicPartitionChannel;
import com.snowflake.kafka.connector.internal.streaming.telemetry.SnowflakeTelemetryChannelStatus;
import com.snowflake.kafka.connector.internal.streaming.v2.ClientRecreator;
import com.snowflake.kafka.connector.internal.streaming.v2.SnowpipeStreamingPartitionChannel;
import com.snowflake.kafka.connector.internal.streaming.v2.channel.PartitionOffsetTracker;
import com.snowflake.kafka.connector.internal.streaming.v2.client.StreamingClientPools;
import com.snowflake.kafka.connector.internal.streaming.v2.evolveschema.PipeSchemaEvolver;
import com.snowflake.kafka.connector.internal.streaming.v2.migration.Ssv1MigrationMode;
import com.snowflake.kafka.connector.internal.telemetry.SnowflakeTelemetryService;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkTaskContext;

/**
 * Manages the lifecycle of {@link TopicPartitionChannel} instances for a single Kafka Connect task.
 * Handles channel creation, opening, closing, and lookup.
 */
public class PartitionChannelManager {

  private static final KCLogger LOGGER = new KCLogger(PartitionChannelManager.class.getName());

  /**
   * Creates a {@link TopicPartitionChannel} for a single partition during {@link #startPartitions}.
   * Production code uses {@link #buildChannel}; tests inject a lambda.
   *
   * <p>{@code offsetSafeToCommit} is the {@link
   * TopicPartitionChannel#getOffsetSafeToCommitWithoutStatus()} of the channel being replaced, or
   * {@link TopicPartitionChannel#NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE} if there is none.
   */
  @FunctionalInterface
  interface PartitionChannelBuilder {
    TopicPartitionChannel build(
        TopicPartition topicPartition,
        String tableName,
        String channelName,
        String pipeName,
        long offsetSafeToCommit);
  }

  private final SnowflakeTelemetryService telemetryService;
  private final KafkaRecordErrorReporter kafkaRecordErrorReporter;
  private final Optional<MetricsJmxReporter> metricsJmxReporter;
  private final TaskMetrics taskMetrics;

  private final SinkTaskContext sinkTaskContext;

  private final SinkTaskConfig taskConfig;
  private final SnowflakeConnectionService conn;

  private final PartitionChannelBuilder partitionChannelBuilder;
  private final Map<String, TopicPartitionChannel> partitionChannels;
  private final Map<String, Boolean> shouldEvolveSchemaCache = new ConcurrentHashMap<>();
  // Whether a table's RECORD_METADATA is a structured OBJECT. Memoized per table (like
  // shouldEvolveSchemaCache) because buildChannel runs once per partition, but the answer is a
  // per-table property that does not change during the task's lifetime -- probing it per partition
  // would issue a redundant DESCRIBE TABLE for every channel.
  private final Map<String, Boolean> recordMetadataStructuredObjectCache =
      new ConcurrentHashMap<>();

  // Shared by the task's channels so each pipe is evolved once per distinct schema.
  private final Optional<PipeSchemaEvolver> pipeSchemaEvolver;

  /**
   * Offset resets submitted by channel init / recovery on the IO thread. Drained by SSV2.insert on
   * the task thread so that sinkTaskContext.offset() is only ever called from the task thread.
   */
  private final ConcurrentHashMap<TopicPartition, Long> pendingOffsetResets =
      new ConcurrentHashMap<>();

  /**
   * The inflight usage each channel last read, keyed by channel identity, and its sum. Guarded by
   * this manager's monitor.
   */
  private final Map<TopicPartitionChannel, InflightUsage> lastReadUsage = new IdentityHashMap<>();

  private long lastReadRows;
  private long lastReadBytes;

  public PartitionChannelManager(
      SnowflakeTelemetryService telemetryService,
      SinkTaskConfig taskConfig,
      KafkaRecordErrorReporter kafkaRecordErrorReporter,
      SinkTaskContext sinkTaskContext,
      Optional<MetricsJmxReporter> metricsJmxReporter,
      TaskMetrics taskMetrics,
      SnowflakeConnectionService conn) {
    this.telemetryService = telemetryService;
    this.taskConfig = taskConfig;
    this.kafkaRecordErrorReporter = kafkaRecordErrorReporter;
    this.sinkTaskContext = sinkTaskContext;
    this.metricsJmxReporter = metricsJmxReporter;
    this.taskMetrics = taskMetrics;
    this.conn = conn;
    this.pipeSchemaEvolver = createPipeSchemaEvolver(taskConfig);
    this.partitionChannelBuilder = this::buildChannel;
    this.partitionChannels = new ConcurrentHashMap<>();
  }

  @VisibleForTesting
  PartitionChannelManager(
      SinkTaskConfig taskConfig, PartitionChannelBuilder partitionChannelBuilder) {
    this(taskConfig, partitionChannelBuilder, Optional.empty());
  }

  @VisibleForTesting
  PartitionChannelManager(
      SinkTaskConfig taskConfig,
      PartitionChannelBuilder partitionChannelBuilder,
      Optional<PipeSchemaEvolver> pipeSchemaEvolver) {
    this.taskConfig = taskConfig;
    this.partitionChannelBuilder = partitionChannelBuilder;
    this.partitionChannels = new ConcurrentHashMap<>();
    this.telemetryService = null;
    this.kafkaRecordErrorReporter = null;
    this.sinkTaskContext = null;
    this.metricsJmxReporter = Optional.empty();
    this.taskMetrics = null;
    this.conn = null;
    this.pipeSchemaEvolver = pipeSchemaEvolver;
  }

  /** Returns an evolver when {@link PipeSchemaEvolver#isEnabled} is true for {@code taskConfig}. */
  private static Optional<PipeSchemaEvolver> createPipeSchemaEvolver(SinkTaskConfig taskConfig) {
    if (!PipeSchemaEvolver.isEnabled(taskConfig)) {
      return Optional.empty();
    }
    LOGGER.info(
        "Evolve-schema enabled for connector: {}, task: {}",
        taskConfig.getConnectorName(),
        taskConfig.getTaskId());
    return Optional.of(new PipeSchemaEvolver());
  }

  /** Gets a unique identifier consisting of connector name, topic name and partition number. */
  @VisibleForTesting
  public static String makeChannelName(
      final String connectorName, final String topic, final int partition) {
    final String separator = "_";
    return connectorName + separator + topic + separator + partition;
  }

  private String getChannelName(TopicPartition topicPartition) {
    return makeChannelName(
        taskConfig.getConnectorName(), topicPartition.topic(), topicPartition.partition());
  }

  private String getTableName(TopicPartition topicPartition) {
    return Utils.getTableName(
        topicPartition.topic(),
        taskConfig.getTopicToTableResolver(),
        taskConfig.isEnableSanitization());
  }

  /**
   * Creates and registers channels for the given partitions.
   *
   * @param partitions collection of topic partitions to open channels for
   * @param tableToPipeMapping pre-resolved mapping of table name to pipe name; the caller is
   *     responsible for ensuring tables exist and resolving the correct pipe for each table
   */
  public void startPartitions(
      Collection<TopicPartition> partitions, Map<String, String> tableToPipeMapping) {
    LOGGER.info(
        "Starting {} partitions for connector: {}, task: {}",
        partitions.size(),
        taskConfig.getConnectorName(),
        taskConfig.getTaskId());

    warmUpStreamingClients(tableToPipeMapping);

    for (TopicPartition topicPartition : partitions) {
      final String tableName = getTableName(topicPartition);
      final String pipeName = tableToPipeMapping.get(tableName);
      final String channelName = getChannelName(topicPartition);

      LOGGER.info(
          "Creating streaming channel {} for {}, table: {}, pipe: {}",
          channelName,
          topicPartition,
          tableName,
          pipeName);

      // A closed channel is restarted here after the table was checked or created again, so the
      // table may be new: evolve it again for each schema.
      pipeSchemaEvolver.ifPresent(evolver -> evolver.forgetPipe(pipeName));
      // A channel replaced while its partition stays assigned may have dropped rows that Kafka has
      // not replayed yet, so the new channel inherits the offset the old one knew was safe.
      final long offsetSafeToCommit =
          getChannel(channelName)
              .map(TopicPartitionChannel::getOffsetSafeToCommitWithoutStatus)
              .orElse(NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE);
      final TopicPartitionChannel partitionChannel =
          partitionChannelBuilder.build(
              topicPartition, tableName, channelName, pipeName, offsetSafeToCommit);

      partitionChannels.put(channelName, partitionChannel);
      LOGGER.info("Successfully created streaming channel: {}", channelName);
    }
  }

  private TopicPartitionChannel buildChannel(
      TopicPartition topicPartition,
      String tableName,
      String channelName,
      String pipeName,
      long offsetSafeToCommit) {

    final StreamingErrorHandler streamingErrorHandler =
        new StreamingErrorHandler(taskConfig, kafkaRecordErrorReporter, telemetryService);
    final StreamingClientProperties streamingClientProperties =
        StreamingClientProperties.from(taskConfig);
    final SnowflakeStreamingIngestClient streamingClient =
        StreamingClientPools.getClient(
            taskConfig.getConnectorName(),
            taskConfig.getTaskId(),
            pipeName,
            taskConfig,
            streamingClientProperties,
            taskMetrics);
    Consumer<Long> onOffsetReset = offset -> pendingOffsetResets.put(topicPartition, offset);
    final ClientRecreator clientRecreator =
        invalidClient ->
            StreamingClientPools.recreateClient(
                taskConfig.getConnectorName(),
                taskConfig.getTaskId(),
                pipeName,
                invalidClient,
                taskConfig,
                streamingClientProperties,
                taskMetrics);
    final PartitionOffsetTracker offsetTracker =
        new PartitionOffsetTracker(channelName, onOffsetReset);
    offsetTracker.setLatestConsumerGroupOffset(offsetSafeToCommit);

    final SnowflakeTelemetryChannelStatus telemetryChannelStatus =
        new SnowflakeTelemetryChannelStatus(
            tableName,
            taskConfig.getConnectorName(),
            channelName,
            System.currentTimeMillis(),
            this.metricsJmxReporter,
            offsetTracker.persistedOffsetRef(),
            offsetTracker.processedOffsetRef(),
            offsetTracker.consumerGroupOffsetRef(),
            offsetTracker.offsetGapCountRef(),
            offsetTracker.offsetGapMissingRecordCountRef());

    final ExecutorService openChannelIoExecutor =
        ThreadPools.getOpenChannelIoExecutor(taskConfig.getConnectorName());

    final boolean shouldEvolveSchema =
        (taskConfig.getValidation() == SnowflakeValidation.CLIENT_SIDE)
            && shouldEvolveSchemaCache.computeIfAbsent(
                tableName,
                t ->
                    conn.shouldEvolveSchema(
                        t,
                        // Under SPCS the configured role is overridden, so check grants against
                        // the session's effective role (null = current role).
                        taskConfig.getAuthenticator().suppliesAmbientIdentity()
                            ? null
                            : taskConfig.getSnowflakeRole()));

    // Gated by a kill-switch (default on). When disabled, treat every table as VARIANT
    // RECORD_METADATA (4.0.x behavior) and skip the probe entirely.
    final boolean isRecordMetadataStructuredObject =
        taskConfig.isStructuredRecordMetadataEnabled()
            && recordMetadataStructuredObjectCache.computeIfAbsent(
                tableName, conn::isRecordMetadataStructuredObject);

    // KC v3 defaulted to V1 channel naming: {topic}_{partition}.
    // Customers who set snowflake.streaming.channel.name.include.connector.name=true
    // in KC v3 used V2 naming: {connectorName}_{topic}_{partition} (same as KC v4).
    final Ssv1MigrationMode ssv1MigrationMode = taskConfig.getSsv1MigrationMode();
    final Optional<String> ssv1ChannelName;
    if (ssv1MigrationMode != Ssv1MigrationMode.SKIP) {
      String topic = topicPartition.topic();
      int partition = topicPartition.partition();
      ssv1ChannelName =
          Optional.of(
              taskConfig.isSsv1MigrationIncludeConnectorName()
                  ? taskConfig.getConnectorName() + "_" + topic + "_" + partition
                  : topic + "_" + partition);
    } else {
      ssv1ChannelName = Optional.empty();
    }

    return new SnowpipeStreamingPartitionChannel(
        tableName,
        channelName,
        pipeName,
        streamingClient,
        clientRecreator,
        openChannelIoExecutor,
        this.telemetryService,
        telemetryChannelStatus,
        offsetTracker,
        taskConfig,
        streamingErrorHandler,
        this.taskMetrics,
        shouldEvolveSchema,
        isRecordMetadataStructuredObject,
        this.conn,
        ssv1ChannelName,
        pipeSchemaEvolver);
  }

  /**
   * Pre-warms the {@link StreamingClientPools} cache by creating clients for all distinct pipes in
   * parallel. Subsequent per-partition calls to {@link StreamingClientPools#getClient} in {@link
   * #buildChannel} will return the cached clients immediately.
   *
   * <p>Skipped when using the test constructor (conn is null).
   */
  private void warmUpStreamingClients(Map<String, String> tableToPipeMapping) {
    if (conn == null) {
      return;
    }

    final StreamingClientProperties streamingClientProperties =
        StreamingClientProperties.from(taskConfig);

    CompletableFuture<?>[] clientFutures =
        tableToPipeMapping.values().stream()
            .distinct()
            .map(
                pipeName ->
                    StreamingClientPools.getClientAsync(
                        taskConfig.getConnectorName(),
                        taskConfig.getTaskId(),
                        pipeName,
                        taskConfig,
                        streamingClientProperties,
                        taskMetrics))
            .toArray(CompletableFuture[]::new);
    try {
      CompletableFuture.allOf(clientFutures).join();
    } catch (CompletionException e) {
      if (e.getCause() instanceof RuntimeException) {
        throw (RuntimeException) e.getCause();
      }
      throw e;
    }
  }

  public void waitForAllChannelsToCommitData() {
    int channelCount = partitionChannels.size();
    if (channelCount == 0) {
      return;
    }

    LOGGER.info("Starting parallel flush for {} channels", channelCount);

    CompletableFuture<?>[] futures =
        partitionChannels.values().stream()
            .map(TopicPartitionChannel::waitForLastProcessedRecordCommitted)
            .toArray(CompletableFuture[]::new);

    CompletableFuture.allOf(futures).join();

    LOGGER.info("Completed parallel flush for {} channels", channelCount);
  }

  public void closeAll() {
    LOGGER.info(
        "Closing all {} partition channels for connector: {}, task: {}",
        partitionChannels.size(),
        taskConfig.getConnectorName(),
        taskConfig.getTaskId());

    CompletableFuture<?>[] futures =
        partitionChannels.values().stream()
            .map(TopicPartitionChannel::closeChannelAsync)
            .toArray(CompletableFuture[]::new);
    CompletableFuture.allOf(futures).join();

    partitionChannels.clear();
    forgetAllLastReads();

    LOGGER.info(
        "Completed closing all partition channels for connector: {}, task: {}",
        taskConfig.getConnectorName(),
        taskConfig.getTaskId());
  }

  /**
   * This function is called during rebalance.
   *
   * <p>All the channels are closed. The client is still active. Upon rebalance, (inside {@link
   * com.snowflake.kafka.connector.SnowflakeSinkTask#open(Collection)} we will reopen the channel.
   *
   * <p>We will wipe the cache partitionChannels so that in {@link
   * com.snowflake.kafka.connector.SnowflakeSinkTask#open(Collection)} we reinstantiate and fetch
   * offsetToken
   *
   * @param partitions a list of topic partition
   */
  public void close(Collection<TopicPartition> partitions) {
    LOGGER.info(
        "Closing {} partitions for connector: {}, task: {}",
        partitions.size(),
        taskConfig.getConnectorName(),
        taskConfig.getTaskId());

    partitions.forEach(pendingOffsetResets::remove);
    partitions.forEach(partition -> getChannel(partition).ifPresent(this::forgetLastRead));

    CompletableFuture<?>[] futures =
        partitions.stream()
            .map(this::getChannel)
            .filter(Optional::isPresent)
            .map(Optional::get)
            .map(
                channel ->
                    channel
                        .closeChannelAsync()
                        .thenAccept(__ -> partitionChannels.remove(channel.getChannelName())))
            .toArray(CompletableFuture[]::new);
    CompletableFuture.allOf(futures).join();

    LOGGER.info(
        "Closed {} partitions, remaining {} open partitions are: {}",
        partitions.size(),
        partitionChannels.size(),
        partitionChannels.keySet().toString());
  }

  /**
   * Atomically drains all pending offset resets submitted by channel init / recovery. Called from
   * the task thread at the beginning of {@code SSV2.insert(Collection)}.
   *
   * <p>Resets for partitions not in {@code assignment} are dropped (with a warning) rather than
   * returned. A rebalance can revoke a partition after a reset was enqueued for it (e.g. an
   * in-flight channel open completing after close re-adds the reset). Rewinding an unassigned
   * partition makes {@code WorkerSinkTask.rewind()} seek a partition the consumer no longer owns
   * and throws "IllegalStateException: No current assignment for partition", killing the task
   * (SNOW-3647384). The partition's new owner re-initializes its own offset on open.
   *
   * @param assignment the partitions currently assigned to this task
   */
  public Map<TopicPartition, Long> drainPendingOffsetResets(Set<TopicPartition> assignment) {
    if (pendingOffsetResets.isEmpty()) {
      return Map.of();
    }
    Map<TopicPartition, Long> drained = new HashMap<>();
    pendingOffsetResets
        .keySet()
        .forEach(
            topicPartition -> {
              Long offset = pendingOffsetResets.remove(topicPartition);
              if (offset == null) {
                return;
              }
              if (assignment.contains(topicPartition)) {
                drained.put(topicPartition, offset);
              } else {
                LOGGER.warn(
                    "Dropping pending offset reset for partition {} (offset {}) that is no longer"
                        + " assigned to this task",
                    topicPartition,
                    offset);
              }
            });
    return drained;
  }

  /** Returns the channel for the given name, or empty if not found. */
  public Optional<TopicPartitionChannel> getChannel(String channelName) {
    return Optional.ofNullable(partitionChannels.get(channelName));
  }

  /** Returns the channel for the given TopicPartition, or empty if not found. */
  public Optional<TopicPartitionChannel> getChannel(TopicPartition topicPartition) {
    String channelName =
        makeChannelName(
            taskConfig.getConnectorName(), topicPartition.topic(), topicPartition.partition());
    return getChannel(channelName);
  }

  public Map<String, TopicPartitionChannel> getPartitionChannels() {
    return partitionChannels;
  }

  /**
   * Inflight rows and bytes summed across every channel owned by this task, including channels on
   * different SDK clients (different pipes). Reads every channel, and resets the usage that {@link
   * #sumInflightUsageReadingAppended} sums to what this read found. If a channel cannot be read,
   * the usage kept from earlier reads is left as it was.
   */
  public synchronized InflightUsage sumInflightUsage() {
    Map<TopicPartitionChannel, InflightUsage> reads = new IdentityHashMap<>();
    long rows = 0;
    long bytes = 0;
    for (TopicPartitionChannel channel : partitionChannels.values()) {
      InflightUsage usage = channel.getInflightUsage();
      reads.put(channel, usage);
      rows += usage.getRows();
      bytes += usage.getBytes();
    }
    lastReadUsage.clear();
    lastReadUsage.putAll(reads);
    lastReadRows = rows;
    lastReadBytes = bytes;
    return new InflightUsage(rows, bytes);
  }

  /**
   * Inflight rows and bytes summed across every channel owned by this task, reading only the
   * channels of {@code appendedPartitions}. Every other channel counts with the usage it last read,
   * or 0 if it was never read. The cost is independent of how many channels the task owns.
   *
   * <p>A channel's usage rises only through this task's appends and falls as Snowflake acknowledges
   * them, or to 0 when its channel closes or reopens. When {@code appendedPartitions} holds every
   * partition appended to since its channel was last read, the result is therefore at least the
   * true sum.
   */
  public synchronized InflightUsage sumInflightUsageReadingAppended(
      Set<TopicPartition> appendedPartitions) {
    for (TopicPartition topicPartition : appendedPartitions) {
      TopicPartitionChannel channel = partitionChannels.get(getChannelName(topicPartition));
      if (channel != null) {
        recordRead(channel, channel.getInflightUsage());
      }
    }
    return new InflightUsage(lastReadRows, lastReadBytes);
  }

  private void recordRead(TopicPartitionChannel channel, InflightUsage usage) {
    InflightUsage previous = lastReadUsage.put(channel, usage);
    if (previous != null) {
      lastReadRows -= previous.getRows();
      lastReadBytes -= previous.getBytes();
    }
    lastReadRows += usage.getRows();
    lastReadBytes += usage.getBytes();
  }

  private synchronized void forgetLastRead(TopicPartitionChannel channel) {
    InflightUsage previous = lastReadUsage.remove(channel);
    if (previous != null) {
      lastReadRows -= previous.getRows();
      lastReadBytes -= previous.getBytes();
    }
  }

  private synchronized void forgetAllLastReads() {
    lastReadUsage.clear();
    lastReadRows = 0;
    lastReadBytes = 0;
  }

  @VisibleForTesting
  void submitPendingOffsetReset(TopicPartition topicPartition, long offset) {
    pendingOffsetResets.put(topicPartition, offset);
  }

  /** Blocks until all partition channels have finished initialization. */
  @VisibleForTesting
  public void awaitAllPartitions() {
    partitionChannels.values().forEach(TopicPartitionChannel::awaitInitialization);
  }
}
