package com.snowflake.kafka.connector.internal.streaming;

import static com.snowflake.kafka.connector.Utils.getTableName;
import static com.snowflake.kafka.connector.internal.streaming.channel.TopicPartitionChannel.NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE;
import static com.snowflake.kafka.connector.internal.streaming.v2.PipeNameProvider.buildDefaultPipeName;

import com.codahale.metrics.MetricRegistry;
import com.google.common.annotations.VisibleForTesting;
import com.snowflake.kafka.connector.ConnectorConfigTools;
import com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams;
import com.snowflake.kafka.connector.Utils;
import com.snowflake.kafka.connector.config.SinkTaskConfig;
import com.snowflake.kafka.connector.config.SnowflakeValidation;
import com.snowflake.kafka.connector.dlq.KafkaRecordErrorReporter;
import com.snowflake.kafka.connector.internal.KCLogger;
import com.snowflake.kafka.connector.internal.SnowflakeConnectionService;
import com.snowflake.kafka.connector.internal.SnowflakeErrors;
import com.snowflake.kafka.connector.internal.SnowflakeSinkService;
import com.snowflake.kafka.connector.internal.metrics.MetricsJmxReporter;
import com.snowflake.kafka.connector.internal.metrics.TaskMetrics;
import com.snowflake.kafka.connector.internal.streaming.channel.InflightUsage;
import com.snowflake.kafka.connector.internal.streaming.channel.TopicPartitionChannel;
import com.snowflake.kafka.connector.internal.streaming.v2.BackpressureException;
import com.snowflake.kafka.connector.internal.streaming.v2.InflightUsageUnavailableException;
import com.snowflake.kafka.connector.internal.streaming.v2.client.StreamingClientPools;
import com.snowflake.kafka.connector.internal.streaming.v2.service.BatchOffsetFetcher;
import com.snowflake.kafka.connector.internal.streaming.v2.service.PartitionChannelManager;
import com.snowflake.kafka.connector.internal.streaming.v2.service.ThreadPools;
import com.snowflake.kafka.connector.records.V3SnowpipeAvroConverter;
import com.snowflake.kafka.connector.streaming.iceberg.IcebergDDLTypes;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;

/**
 * This is per task configuration. A task can be assigned multiple partitions. Major methods are
 * startTask, insert, getOffset and close methods.
 *
 * <p>StartTask: Called when partitions are assigned. Responsible for generating the POJOs.
 *
 * <p>Insert and getOffset are called when {@link
 * com.snowflake.kafka.connector.SnowflakeSinkTask#put(Collection)} and {@link
 * com.snowflake.kafka.connector.SnowflakeSinkTask#preCommit(Map)} APIs are called.
 *
 * <p>This implementation of SinkService uses Streaming Snowpipe (Streaming Ingestion)
 *
 * <p>Hence this initializes the channel, opens, closes. The StreamingIngestChannel resides inside
 * {@link TopicPartitionChannel} which is per partition.
 */
public class SnowflakeSinkServiceV2 implements SnowflakeSinkService {

  private static final KCLogger LOGGER = new KCLogger(SnowflakeSinkServiceV2.class.getName());

  private final SnowflakeConnectionService conn;

  private final Optional<MetricsJmxReporter> metricsJmxReporter;
  private final String connectorName;

  private final SinkTaskConfig taskConfig;
  private final SinkTaskContext sinkTaskContext;

  private final BatchOffsetFetcher batchOffsetFetcher;

  private final PartitionChannelManager channelManager;
  private final TaskMetrics taskMetrics;

  /** Cooldown duration after a backpressure event before retrying inserts. */
  static final Duration BACKPRESSURE_COOLDOWN = Duration.ofSeconds(1);

  /** Timestamp until which all inserts are skipped due to backpressure. */
  @VisibleForTesting Instant backpressureUntil = Instant.MIN;

  /** Longest stretch of consecutive unavailable inflight reads before the task fails. */
  static final Duration MAX_INFLIGHT_USAGE_UNAVAILABLE = Duration.ofMinutes(5);

  /**
   * Longest Kafka Connect waits before the next poll while the task's partitions are paused for the
   * inflight cap. Each poll then ends in a put that re-reads the inflight usage.
   */
  static final long INFLIGHT_PAUSED_POLL_TIMEOUT_MS = 100;

  /**
   * A run of unavailable inflight reads ends after this long without a failed read, so an idle
   * stretch between two failures does not count toward {@link #MAX_INFLIGHT_USAGE_UNAVAILABLE}.
   */
  static final Duration INFLIGHT_UNAVAILABLE_STRETCH_GAP = Duration.ofMinutes(1);

  /** Minimum interval between two task inflight cap WARN logs, and between two ERROR logs. */
  static final Duration INFLIGHT_LOG_INTERVAL = Duration.ofMinutes(1);

  @VisibleForTesting Clock clock = Clock.systemUTC();

  /** When the last unavailable inflight read was logged at ERROR. */
  private Instant lastInflightUnavailableLog = Instant.MIN;

  /** When a reached task inflight cap was last logged at WARN. */
  private Instant lastInflightCapLog = Instant.MIN;

  /**
   * The partitions this task paused because its inflight usage reached a cap. Empty while the task
   * is not paused. Used only on the task thread.
   */
  private final Set<TopicPartition> inflightPausedPartitions = new HashSet<>();

  /** Times the task paused for the inflight cap since the last WARN. */
  private long inflightCapPausesSinceLog = 0;

  /** First of the current run of unavailable inflight reads, or null after a readable one. */
  private Instant inflightUnavailableSince = null;

  /** Last unavailable inflight read of the current run. */
  private Instant inflightUnavailableLast = null;

  public SnowflakeSinkServiceV2(
      SnowflakeConnectionService conn,
      SinkTaskConfig taskConfig,
      KafkaRecordErrorReporter recordErrorReporter,
      SinkTaskContext sinkTaskContext,
      Optional<MetricsJmxReporter> metricsJmxReporter,
      TaskMetrics taskMetrics) {
    this(
        conn,
        taskConfig,
        sinkTaskContext,
        metricsJmxReporter,
        () ->
            new BatchOffsetFetcher(
                taskConfig.getConnectorName(),
                taskConfig.getTaskId(),
                taskConfig,
                ThreadPools.getIoExecutor(taskConfig.getConnectorName()),
                taskMetrics),
        () ->
            new PartitionChannelManager(
                conn.getTelemetryClient(),
                taskConfig,
                recordErrorReporter,
                sinkTaskContext,
                metricsJmxReporter,
                taskMetrics,
                conn),
        taskMetrics);
  }

  SnowflakeSinkServiceV2(
      SnowflakeConnectionService conn,
      SinkTaskConfig taskConfig,
      SinkTaskContext sinkTaskContext,
      Optional<MetricsJmxReporter> metricsJmxReporter,
      Supplier<BatchOffsetFetcher> batchOffsetFetcherFactory,
      Supplier<PartitionChannelManager> channelManagerFactory,
      TaskMetrics taskMetrics) {
    if (conn == null || conn.isClosed()) {
      throw SnowflakeErrors.ERROR_5010.getException();
    }
    this.conn = conn;
    this.taskConfig = taskConfig;
    this.sinkTaskContext = sinkTaskContext;
    this.metricsJmxReporter = metricsJmxReporter;

    this.connectorName = taskConfig.getConnectorName();

    ThreadPools.registerTask(this.connectorName, taskConfig);

    this.taskMetrics = taskMetrics;
    this.batchOffsetFetcher = batchOffsetFetcherFactory.get();
    this.channelManager = channelManagerFactory.get();

    ensureErrorLoggingOnExistingTables();
    // Log validation configuration for operator visibility
    logValidationConfiguration();

    LOGGER.info(
        "SnowflakeSinkServiceV2 initialized for connector: {}, task: {}, tolerateErrors: {},"
            + " enableSanitization: {}",
        this.connectorName,
        taskConfig.getTaskId(),
        taskConfig.isTolerateErrors(),
        taskConfig.isEnableSanitization());
  }

  /**
   * Under server-side validation, enables ERROR_LOGGING on existing target tables that lack it so
   * rejected rows are persisted in the table's error table. Only warns when {@link
   * SinkTaskConfig#isValidationEnableErrorTableOnExistingTables()} is false. Tables that do not
   * exist yet are skipped because they are created with ERROR_LOGGING enabled.
   *
   * @throws com.snowflake.kafka.connector.internal.SnowflakeKafkaConnectorException if
   *     ERROR_LOGGING cannot be enabled
   */
  private void ensureErrorLoggingOnExistingTables() {
    if (taskConfig.getValidation() == SnowflakeValidation.CLIENT_SIDE) {
      return;
    }
    // Check each target table for ERROR_LOGGING.
    // Note: makes up to 3 network calls per table (tableExist + isIcebergTable +
    // hasErrorLoggingEnabled). Acceptable at startup; only runs once per task constructor.
    Set<String> uniqueTables = new HashSet<>(taskConfig.getTopicToTableResolver().tableNames());
    for (String tableName : uniqueTables) {
      if (!conn.tableExist(tableName)) {
        // Table doesn't exist yet — will be auto-created with ERROR_LOGGING = TRUE
        continue;
      }
      if (!conn.hasErrorLoggingEnabled(tableName)) {
        if (taskConfig.isValidationEnableErrorTableOnExistingTables()) {
          LOGGER.info(
              "Table '{}' does not have ERROR_LOGGING enabled, enabling it so invalid records"
                  + " are persisted in the error table.",
              tableName);
          conn.enableErrorLogging(tableName);
          continue;
        }
        LOGGER.warn(
            "Table '{}' does not have ERROR_LOGGING enabled. In v4 high-throughput mode,"
                + " invalid records will be silently dropped. Run: ALTER TABLE \"{}\" SET"
                + " ERROR_LOGGING = TRUE",
            tableName,
            tableName);
      } else {
        LOGGER.info("Table '{}' has ERROR_LOGGING enabled — error table is active.", tableName);
      }
    }
  }

  /**
   * Logs whether client-side validation error handling is safe: failures route to the DLQ topic or
   * abort the task, rather than being silently dropped. No-op under server-side validation.
   */
  private void logValidationConfiguration() {
    String errorsTolerance =
        taskConfig.isTolerateErrors()
            ? ConnectorConfigTools.ErrorTolerance.ALL.toString()
            : ConnectorConfigTools.ErrorTolerance.NONE.toString();
    String dlqTopic = taskConfig.getDlqTopicName();

    boolean dlqConfigured = dlqTopic != null && !dlqTopic.trim().isEmpty();
    boolean tolerateAll = "all".equalsIgnoreCase(errorsTolerance);

    if (taskConfig.getValidation() != SnowflakeValidation.CLIENT_SIDE) {
      return;
    }

    // VALIDATION ENABLED
    // Verify safe error handling configuration
    if (tolerateAll) {
      if (dlqConfigured) {
        // SAFE: Validation errors route to DLQ
        LOGGER.info(
            "Client-side validation enabled with errors.tolerance=all. "
                + "Validation failures will route to DLQ topic: {}",
            dlqTopic);
      } else {
        // UNSAFE: Validation errors are silently dropped
        LOGGER.error(
            "UNSAFE CONFIGURATION: Client-side validation enabled with errors.tolerance=all but NO"
                + " DLQ configured. "
                + "Invalid records will be SILENTLY DROPPED causing data loss. "
                + "Configure '{}' to preserve failed records, or set errors.tolerance=none to abort"
                + " on errors.",
            KafkaConnectorConfigParams.ERRORS_DEAD_LETTER_QUEUE_TOPIC_NAME_CONFIG);
        // Note: Not throwing exception to allow connector to start, but logging ERROR
        // Operators can decide if they want to fail fast by checking logs
      }
    } else {
      // SAFE: Task aborts on validation failure (errors.tolerance=none)
      LOGGER.info(
          "Client-side validation enabled with errors.tolerance=none. "
              + "Validation failures will abort the task (safe - prevents data loss){}.",
          dlqConfigured ? " DLQ configured but only used when errors.tolerance=all" : "");
    }
  }

  /**
   * Creates a table if it doesnt exist in Snowflake.
   *
   * <p>Initializes the Channel and partitionsToChannel map with new instance of {@link
   * TopicPartitionChannel}
   *
   * @param topicPartition TopicPartition passed from Kafka
   */
  @Override
  public void startPartition(TopicPartition topicPartition) {
    startPartitions(Set.of(topicPartition));
  }

  /**
   * Ensures tables and pipes exist in Snowflake, then delegates channel creation to the {@link
   * PartitionChannelManager}.
   *
   * @param partitions collection of topic partition
   */
  @Override
  public void startPartitions(Collection<TopicPartition> partitions) {
    final Map<String, String> tableToPipeMapping = new HashMap<>();

    final Collection<String> uniqueTopics =
        partitions.stream().map(TopicPartition::topic).collect(Collectors.toSet());

    for (String topic : uniqueTopics) {
      final String tableName =
          getTableName(
              topic, taskConfig.getTopicToTableResolver(), taskConfig.isEnableSanitization());
      createTableIfNotExists(tableName);

      // Client-side validation only supports default pipes.
      // When validation is enabled, reject non-default pipes (pipes whose name equals the table
      // name) because validation assumptions may not hold for user-created pipes.
      //
      // table.type=none's only job is to NOT auto-create the TABLE — already enforced in
      // createTableIfNotExists (which throws for NONE when the table is missing). The default pipe
      // is always connector-managed (created lazily at first ingest), so requiring a pre-existing
      // pipe under 'none' was wrong: the pipe does not need to exist at startup regardless of
      // table.type.
      final String targetPipeName;
      if (taskConfig.getValidation() == SnowflakeValidation.CLIENT_SIDE) {
        if (this.conn.pipeExist(tableName)) {
          throw SnowflakeErrors.ERROR_0032.getException("table: " + tableName);
        }
        targetPipeName = buildDefaultPipeName(tableName);
      } else {
        // When validation is disabled (high-performance mode), allow non-default pipes.
        final boolean pipeExists = this.conn.pipeExist(tableName);
        targetPipeName = pipeExists ? tableName : buildDefaultPipeName(tableName);
      }

      tableToPipeMapping.put(tableName, targetPipeName);
      LOGGER.info("Table: {}, using pipe: {}", tableName, targetPipeName);
    }

    channelManager.startPartitions(partitions, tableToPipeMapping);

    if (!inflightPausedPartitions.isEmpty()) {
      // The task is paused for the inflight cap: the new partitions must not deliver records
      // before the next check, which Connect runs within the poll timeout set here.
      Set<TopicPartition> toPause = new HashSet<>(partitions);
      toPause.retainAll(sinkTaskContext.assignment());
      toPause.removeAll(inflightPausedPartitions);
      if (!toPause.isEmpty()) {
        sinkTaskContext.pause(toPause.toArray(new TopicPartition[0]));
        inflightPausedPartitions.addAll(toPause);
      }
      sinkTaskContext.timeout(INFLIGHT_PAUSED_POLL_TIMEOUT_MS);
    }
  }

  @VisibleForTesting
  void createTableIfNotExists(final String tableName) {
    if (this.conn.tableExist(tableName)) {
      // Existing table: use it as-is, regardless of the configured table.type (which only governs
      // auto-creation). (For table.type=none, pipe existence is asserted in startPartitions.)
      LOGGER.info(
          "Using existing table {} (snowflake.autocreate.table.type={}).",
          tableName,
          taskConfig.getAutocreatedTableType().configValue());
      // Validate that the existing RECORD_METADATA structured-OBJECT schema (managed-Iceberg v2)
      // contains all fields the connector emits. A missing declared field causes the strict v2
      // typed-OBJECT cast to reject every row with "Typed object schema mismatch in conversion";
      // fail fast here so the operator can fix the table rather than silently losing data.
      if (taskConfig.isStructuredRecordMetadataEnabled()
          && this.conn.isRecordMetadataStructuredObject(tableName)) {
        validateStructuredObjectMetadataSchema(tableName);
      }
      return;
    }
    switch (taskConfig.getAutocreatedTableType()) {
      case ICEBERG:
        // Non-schematized Iceberg stores the raw record in a RECORD_CONTENT VARIANT column, which
        // is only supported on Iceberg format v3. Auto-creating without ICEBERG_VERSION=3 yields a
        // v2 table (the default) that cannot hold RECORD_CONTENT, so fail fast at startup instead
        // of mysteriously at ingest time.
        // Tolerate an optionally-quoted value (ICEBERG_VERSION=3 or ICEBERG_VERSION='3'); the
        // (?!\\d) guard still rejects 30/31/etc.
        final boolean icebergV3Requested =
            taskConfig
                .getIcebergCreateTableOptions()
                .orElse("")
                .matches("(?is).*ICEBERG_VERSION\\s*=\\s*'?3'?(?!\\d).*");
        if (!taskConfig.isEnableSchematization() && !icebergV3Requested) {
          throw SnowflakeErrors.ERROR_0034.getException(
              "Auto-creating Iceberg table '"
                  + tableName
                  + "' with snowflake.enable.schematization=false requires ICEBERG_VERSION=3 in"
                  + " snowflake.iceberg.create.table.options: the raw record is stored in a"
                  + " RECORD_CONTENT VARIANT column, supported only on Iceberg format v3.");
        }
        LOGGER.info(
            "Creating new Iceberg table {} (createTableOptions='{}').",
            tableName,
            taskConfig.getIcebergCreateTableOptions().orElse(""));
        this.conn.createIcebergTableWithOnlyMetadataColumn(
            tableName, taskConfig.getIcebergCreateTableOptions().orElse(""));
        break;
      case NONE:
        // Missing table + none: fail loudly and tell the operator their two ways out.
        throw SnowflakeErrors.ERROR_0034.getException(
            "Table '"
                + tableName
                + "' does not exist and snowflake.autocreate.table.type=none. Either create the"
                + " table yourself, or set snowflake.autocreate.table.type=snowflake|iceberg so"
                + " the connector creates the table for you.");
      case SNOWFLAKE:
      default:
        LOGGER.info("Creating new table {}.", tableName);
        this.conn.createTableWithOnlyMetadataColumn(tableName);
        // A bare CREATE TABLE honors a schema/database/account
        // DEFAULT_METADATA_WRITE_FORMAT=ICEBERG,
        // which yields a managed-Iceberg table even though this config asked for a standard (FDN)
        // table. That is a benign surprise -- the connector ingests into the Iceberg table fine --
        // so
        // just warn. Combos that would actually fail (Iceberg v2 rejecting the VARIANT metadata
        // column, or a missing external volume) already fail loudly in the create above.
        if (this.conn.isIcebergTable(tableName)) {
          LOGGER.warn(
              "Auto-created table '{}' is a managed-Iceberg table, not a standard (FDN) table,"
                  + " despite snowflake.autocreate.table.type=snowflake -- most likely the target"
                  + " schema/database/account has DEFAULT_METADATA_WRITE_FORMAT=ICEBERG. Ingestion"
                  + " will proceed against the Iceberg table. Set snowflake.autocreate.table.type="
                  + "iceberg to make this explicit, or unset DEFAULT_METADATA_WRITE_FORMAT.",
              tableName);
        }
    }
  }

  /**
   * Validates that an existing table's {@code RECORD_METADATA} structured-OBJECT schema exactly
   * matches the connector's expected field set ({@link
   * com.snowflake.kafka.connector.records.SnowflakeSinkRecord#ICEBERG_METADATA_FIELDS}).
   *
   * <p>Called only when {@code conn.isRecordMetadataStructuredObject(tableName)} is true (managed-
   * Iceberg v2). The v2 strict typed-OBJECT cast rejects any row whose map is missing a declared
   * OBJECT sub-field, so both missing fields (rows rejected) and extra fields (connector never
   * emits them, so always absent → rows rejected) are fatal. Delegates the comparison to {@link
   * IcebergDDLTypes#validateRecordMetadataFields}.
   *
   * @throws com.snowflake.kafka.connector.internal.SnowflakeKafkaConnectorException (ERROR_0035)
   *     when any connector field is missing from, or any extra field is present in, the table's
   *     OBJECT schema
   */
  @VisibleForTesting
  void validateStructuredObjectMetadataSchema(String tableName) {
    List<String> fieldNames =
        this.conn.getStructuredObjectFieldNames(tableName, Utils.TABLE_COLUMN_METADATA);
    if (fieldNames.isEmpty()) {
      // This method is only called when RECORD_METADATA is confirmed to be a structured OBJECT
      // (isRecordMetadataStructuredObject == true), so it MUST have declared sub-fields. An empty
      // result means we could not read them (query error, or the table is not in the session's
      // current database/schema). Do NOT proceed: the strict v2 typed-OBJECT cast would then reject
      // every row at ingest, silently routing all data to the error table. Fail fast instead so the
      // operator can fix it -- this is exactly the failure mode this validation exists to prevent.
      throw SnowflakeErrors.ERROR_0035.getException(
          "Cannot validate the structured-OBJECT RECORD_METADATA schema for table '"
              + tableName
              + "': INFORMATION_SCHEMA.FIELDS returned no sub-fields for the RECORD_METADATA"
              + " column, even though the column is a structured OBJECT. This usually means the"
              + " table is not in the connector's configured database/schema. Ensure"
              + " snowflake.database.name and snowflake.schema.name match the table's location.");
    }
    IcebergDDLTypes.validateRecordMetadataFields(tableName, new HashSet<>(fieldNames));
  }

  private Set<TopicPartition> currentlyInitializing(Collection<TopicPartition> partitions) {
    return partitions.stream()
        .filter(
            tp -> {
              return channelManager
                  .getChannel(tp)
                  .map(TopicPartitionChannel::isInitializing)
                  .orElse(false);
            })
        .collect(Collectors.toSet());
  }

  /**
   * @param records records coming from Kafka. Please note, they are not just from single topic and
   *     partition. It depends on the kafka connect worker node which can consume from multiple
   *     Topic and multiple Partitions
   */
  @Override
  public void insert(final Collection<SinkRecord> records) {
    // Materialize the current assignment once. The connector must never ingest into or rewind a
    // partition it no longer owns: a rebalance can revoke a partition, and seeking it would make
    // WorkerSinkTask.rewind() throw "IllegalStateException: No current assignment for partition"
    // and kill the task (SNOW-3647384).
    Set<TopicPartition> assignment = sinkTaskContext.assignment();

    // Skip partitions for which the partition-channel bridge is currently being initialized.
    Set<TopicPartition> partitions =
        records.stream()
            .map(record -> new TopicPartition(record.topic(), record.kafkaPartition()))
            .collect(Collectors.toSet());
    // Kafka Connect only delivers records for partitions currently assigned to this task. If this
    // did not hold we would ingest data for a partition we don't own without ever rewinding it.
    if (taskConfig.isAssertPartitionAssignmentEnabled() && !assignment.containsAll(partitions)) {
      throw new IllegalStateException(
          "Received records for partitions not in the current assignment: "
              + partitions.stream()
                  .filter(partition -> !assignment.contains(partition))
                  .collect(Collectors.toSet())
              + " (assignment="
              + assignment
              + ")");
    }

    Set<TopicPartition> initializingPartitions = currentlyInitializing(partitions);
    if (!initializingPartitions.isEmpty()) {
      LOGGER.debug(
          "Skipping put for {}/{} partitions that are currently being initialized: {}",
          initializingPartitions.size(),
          partitions.size(),
          initializingPartitions);
    }

    // If still in cooldown from a recent backpressure event, treat all partitions as
    // backpressured so we skip the entire batch and give the SDK time to drain.
    boolean skipAllPartitions = false;
    if (clock.instant().isBefore(backpressureUntil)) {
      LOGGER.debug(
          "Backpressure cooldown active until {}. Skipping entire batch.", backpressureUntil);
      skipAllPartitions = true;
    }

    boolean newBackpressure = false;

    Map<TopicPartition, Long> offsetsToRewindTo = new HashMap<>();

    // Drain offset resets submitted by channel init / recovery on the IO thread.
    // These partitions are skipped in this batch and rewound at the end.
    // They will be processed normally in the next batch.
    // This is so that sinkTaskContext.offset() is only ever called from this (task) thread.
    // Pass the current assignment so resets for partitions revoked by a rebalance are dropped
    // rather than rewound (SNOW-3647384).
    Map<TopicPartition, Long> pendingResets = channelManager.drainPendingOffsetResets(assignment);
    if (!pendingResets.isEmpty()) {
      LOGGER.info("Draining {} pending offset resets: {}", pendingResets.size(), pendingResets);
      offsetsToRewindTo.putAll(pendingResets);

      // Count channels recovering while this batch carries records past their resume offset -- the
      // PROD-538073 data-loss interleaving. Benign post-fix; tracked for cross-version trending.
      for (TopicPartition tp : detectRecoverySkipConflicts(pendingResets, records)) {
        channelManager
            .getChannel(tp)
            .ifPresent(TopicPartitionChannel::incRecoverySkipConflictCount);
      }
    }

    for (SinkRecord record : records) {
      // check if it needs to handle null value records
      if (shouldSkipNullValue(record)) {
        continue;
      }

      TopicPartition tp = new TopicPartition(record.topic(), record.kafkaPartition());

      if (offsetsToRewindTo.containsKey(tp)) {
        // We've already skipped a record in this partition, so should also skip the remaining
        // records in this partition.
        continue;
      }
      if (skipAllPartitions || initializingPartitions.contains(tp)) {
        // Make sure we store the first record in each partition that we skipped so we can correctly
        // rewind the offset.
        offsetsToRewindTo.putIfAbsent(tp, record.kafkaOffset());
        continue;
      }

      try {
        if (!insert(record)) {
          offsetsToRewindTo.putIfAbsent(tp, record.kafkaOffset());
        }
      } catch (BackpressureException e) {
        LOGGER.warn(
            "Backpressure on partition {}. Skipping remaining records for this partition."
                + " Exception: {}",
            tp,
            e.getMessage());
        taskMetrics.incBackpressureRewindCount();
        offsetsToRewindTo.putIfAbsent(tp, record.kafkaOffset());
        skipAllPartitions = true;
        newBackpressure = true;
      }
    }

    if (newBackpressure) {
      backpressureUntil = clock.instant().plus(BACKPRESSURE_COOLDOWN);
      LOGGER.info("Backpressure cooldown set until {}", backpressureUntil);
    }

    if (!offsetsToRewindTo.isEmpty()) {
      // Defense-in-depth against SNOW-3647384: drainPendingOffsetResets already dropped revoked
      // partitions and the skipped-record offsets come from `partitions` (asserted assigned above),
      // so every rewind must target a currently-assigned partition. Guards any future path that
      // could add an unassigned partition to offsetsToRewindTo before the seek.
      if (taskConfig.isAssertPartitionAssignmentEnabled()
          && !assignment.containsAll(offsetsToRewindTo.keySet())) {
        throw new IllegalStateException(
            "Attempting to rewind partitions not in the current assignment: "
                + offsetsToRewindTo.keySet().stream()
                    .filter(partition -> !assignment.contains(partition))
                    .collect(Collectors.toSet())
                + " (assignment="
                + assignment
                + ")");
      }
      LOGGER.info("Rewinding offsets for skipped partitions: {}", offsetsToRewindTo);
      sinkTaskContext.offset(offsetsToRewindTo);
    }

    applyTaskInflightCap(assignment, partitions);
  }

  private static boolean reachesCap(InflightUsage usage, long maxRows, long maxBytes) {
    return (maxRows > 0 && usage.getRows() >= maxRows)
        || (maxBytes > 0 && usage.getBytes() >= maxBytes);
  }

  /**
   * Pauses or resumes this task's partitions according to its summed inflight usage, at the end of
   * every put that carried records and of every put while paused.
   *
   * <p>While under both caps the check reads only the channels of {@code appended}, plus every
   * channel when the result reaches a cap. At or over a cap, or when the usage cannot be read, it
   * pauses every assigned partition this task has not paused yet, and asks Kafka Connect to poll
   * again within {@link #INFLIGHT_PAUSED_POLL_TIMEOUT_MS}. Connect then delivers no records for the
   * paused partitions and calls put with an empty batch, which reads every channel again, and
   * resumes the paused partitions that are still assigned once the usage is under both caps.
   *
   * <p>Records are appended before the check, so a task can exceed a cap by at most one batch.
   */
  private void applyTaskInflightCap(Set<TopicPartition> assignment, Set<TopicPartition> appended) {
    long maxRows = taskConfig.getMaxTaskInflightRows();
    long maxBytes = taskConfig.getMaxTaskInflightBytes();
    if (maxRows <= 0 && maxBytes <= 0) {
      return;
    }
    boolean wasPaused = !inflightPausedPartitions.isEmpty();
    if (appended.isEmpty() && !wasPaused) {
      return;
    }

    InflightUsage usage = null;
    boolean capped;
    try {
      usage = readTaskInflightUsage(wasPaused ? null : appended, maxRows, maxBytes);
      capped = reachesCap(usage, maxRows, maxBytes);
    } catch (InflightUsageUnavailableException e) {
      capped = true;
    }

    if (capped) {
      Set<TopicPartition> toPause = new HashSet<>(assignment);
      toPause.removeAll(inflightPausedPartitions);
      if (!toPause.isEmpty()) {
        sinkTaskContext.pause(toPause.toArray(new TopicPartition[0]));
        inflightPausedPartitions.addAll(toPause);
      }
      if (!wasPaused) {
        taskMetrics.incInflightCapPauseCount();
        logInflightCapPause(usage, maxRows, maxBytes, toPause.size());
      }
      // Connect forgets this timeout when it polls, so it is asked for again on every put.
      sinkTaskContext.timeout(INFLIGHT_PAUSED_POLL_TIMEOUT_MS);
    } else if (wasPaused) {
      resumeInflightPausedPartitions(assignment);
    }
  }

  /** Resumes the partitions this task paused that are still assigned to it. */
  private void resumeInflightPausedPartitions(Set<TopicPartition> assignment) {
    Set<TopicPartition> toResume = new HashSet<>(inflightPausedPartitions);
    toResume.retainAll(assignment);
    inflightPausedPartitions.clear();
    if (!toResume.isEmpty()) {
      sinkTaskContext.resume(toResume.toArray(new TopicPartition[0]));
    }
  }

  /**
   * The task's summed inflight rows and bytes. Reads only the channels of {@code appended} when it
   * is given and the sum stays under both caps, and every channel otherwise.
   *
   * @throws InflightUsageUnavailableException if the usage cannot be read, after recording it
   * @throws ConnectException if the usage has been unavailable, with no gap of {@link
   *     #INFLIGHT_UNAVAILABLE_STRETCH_GAP} between failed reads, for longer than {@link
   *     #MAX_INFLIGHT_USAGE_UNAVAILABLE}
   */
  private InflightUsage readTaskInflightUsage(
      Set<TopicPartition> appended, long maxRows, long maxBytes) {
    final InflightUsage usage;
    try {
      if (appended == null) {
        usage = channelManager.sumInflightUsage();
      } else {
        // Acknowledgements since a channel's last read can only lower its usage, so a cached sum
        // under both caps proves the true sum is under them. A cached sum at a cap is decided on a
        // read of every channel. A failed read pauses the task, and a paused task reads every
        // channel, so no channel is left unread.
        InflightUsage cached = channelManager.sumInflightUsageReadingAppended(appended);
        usage = reachesCap(cached, maxRows, maxBytes) ? channelManager.sumInflightUsage() : cached;
      }
    } catch (InflightUsageUnavailableException e) {
      recordInflightUnavailable(e, maxRows, maxBytes);
      throw e;
    }
    inflightUnavailableSince = null;
    inflightUnavailableLast = null;
    return usage;
  }

  /** Logs WARN at most once per {@link #INFLIGHT_LOG_INTERVAL} while the task keeps pausing. */
  private void logInflightCapPause(
      InflightUsage usage, long maxRows, long maxBytes, int pausedPartitionCount) {
    inflightCapPausesSinceLog++;
    if (usage == null) {
      // The ERROR for unreadable usage already reports this pause.
      return;
    }
    Instant now = clock.instant();
    if (!now.isBefore(lastInflightCapLog.plus(INFLIGHT_LOG_INTERVAL))) {
      LOGGER.warn(
          "Task inflight cap reached, pausing {} partitions: rows {} (cap {}), bytes {} (cap {})."
              + " Paused {} times since the last report.",
          pausedPartitionCount,
          usage.getRows(),
          maxRows,
          usage.getBytes(),
          maxBytes,
          inflightCapPausesSinceLog);
      lastInflightCapLog = now;
      inflightCapPausesSinceLog = 0;
    }
  }

  private void recordInflightUnavailable(
      InflightUsageUnavailableException e, long maxRows, long maxBytes) {
    Instant now = clock.instant();
    if (inflightUnavailableLast == null
        || Duration.between(inflightUnavailableLast, now)
                .compareTo(INFLIGHT_UNAVAILABLE_STRETCH_GAP)
            > 0) {
      inflightUnavailableSince = now;
    } else if (Duration.between(inflightUnavailableSince, now)
            .compareTo(MAX_INFLIGHT_USAGE_UNAVAILABLE)
        > 0) {
      throw new ConnectException(
          String.format(
              "Task inflight usage has been unavailable since %s, longer than %d minutes, while"
                  + " %s or %s is enabled. Failing the task so it restarts.",
              inflightUnavailableSince,
              MAX_INFLIGHT_USAGE_UNAVAILABLE.toMinutes(),
              KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_MAX_TASK_INFLIGHT_ROWS,
              KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_MAX_TASK_INFLIGHT_MEGABYTES),
          e);
    }
    inflightUnavailableLast = now;
    if (!now.isBefore(lastInflightUnavailableLog.plus(INFLIGHT_LOG_INTERVAL))) {
      lastInflightUnavailableLog = now;
      LOGGER.error(
          String.format(
              "Task inflight usage unavailable since %s, treating the task inflight cap as"
                  + " reached (caps: rows %d, bytes %d)",
              inflightUnavailableSince, maxRows, maxBytes),
          e);
    }
  }

  /**
   * Returns the set of channels for which:
   *
   * <ol>
   *   <li>we enqueued an offset rewind (a pending reset in {@code pendingResets}), and
   *   <li>the current batch contains only records with higher offsets than that rewind offset.
   * </ol>
   *
   * <p>For such channels we must take care NOT to rewind to the beginning of the current batch, or
   * we would skip the records between the rewind offset and the batch — exactly the PROD-538073
   * data-loss interleaving (the pre-SNOW-3574225 code rewound to a skipped record's offset instead
   * of the recovery offset). A batch that includes a record at or below the rewind offset (e.g.
   * {@code [51, 52, 53]} after a reset to 51, which also covers ordinary channel init) is NOT a
   * conflict — nothing is dropped.
   *
   * <p>The fix preserves the recovery offset, so any conflict counted here is benign today; a
   * rising cross-version trend means the risky interleaving is more frequent or a regression has
   * returned.
   */
  static Set<TopicPartition> detectRecoverySkipConflicts(
      Map<TopicPartition, Long> pendingResets, Collection<SinkRecord> records) {
    if (pendingResets.isEmpty()) {
      return Collections.emptySet();
    }
    Set<TopicPartition> partitionsWithRecordsAfterRewindOffset = new HashSet<>();
    Set<TopicPartition> partitionsWithRecordsBeforeOrOnRewindOffset = new HashSet<>();
    for (SinkRecord record : records) {
      TopicPartition tp = new TopicPartition(record.topic(), record.kafkaPartition());
      Long rewindOffset = pendingResets.get(tp);
      if (rewindOffset == null) {
        continue;
      }
      if (record.kafkaOffset() <= rewindOffset) {
        partitionsWithRecordsBeforeOrOnRewindOffset.add(tp);
      } else {
        partitionsWithRecordsAfterRewindOffset.add(tp);
      }
    }
    partitionsWithRecordsAfterRewindOffset.removeAll(partitionsWithRecordsBeforeOrOnRewindOffset);
    return partitionsWithRecordsAfterRewindOffset;
  }

  /**
   * Inserts individual records into buffer. It fetches the TopicPartitionChannel from the map and
   * then each partition(Streaming channel) calls its respective appendRows API
   */
  @Override
  public boolean insert(SinkRecord record) {
    LOGGER.trace("Inserting record: {}", record);

    TopicPartition topicPartition = new TopicPartition(record.topic(), record.kafkaPartition());

    // Initialize a new topic partition if it's not in the cache or if the channel is closed.
    if (channelManager
        .getChannel(topicPartition)
        .map(TopicPartitionChannel::isChannelClosed)
        .orElse(true)) {
      LOGGER.warn("Streaming channel doesn't exist or is closed for {}", topicPartition);
      startPartition(topicPartition);
      return false;
    }

    TopicPartitionChannel channel =
        channelManager
            .getChannel(topicPartition)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Channel for " + topicPartition + " not found after startPartition"));

    return channel.insertRecord(record);
  }

  private boolean shouldSkipNullValue(SinkRecord record) {
    if (taskConfig.getBehaviorOnNullValues() == ConnectorConfigTools.BehaviorOnNullValues.DEFAULT) {
      return false;
    }
    if (record.value() == null || V3SnowpipeAvroConverter.isNullValue(record.value())) {
      LOGGER.debug(
          "Null valued record from topic '{}', partition {} and offset {} was skipped.",
          record.topic(),
          record.kafkaPartition(),
          record.kafkaOffset());
      return true;
    }
    return false;
  }

  @Override
  public long getOffset(TopicPartition topicPartition) {
    return getCommittedOffsets(Collections.singleton(topicPartition))
        .getOrDefault(topicPartition, NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE);
  }

  @Override
  public Map<TopicPartition, Long> getCommittedOffsets(
      final Collection<TopicPartition> partitions) {

    // A channel that is still opening has no status to fetch. It still reports the offset it knows
    // is safe, because Kafka Connect commits a partition left out of preCommit at its last rewind
    // target, which can be past rows that never reached Snowflake.
    Set<TopicPartition> initializingPartitions = currentlyInitializing(partitions);
    Map<TopicPartition, Long> initializingOffsets = new HashMap<>();
    for (TopicPartition tp : initializingPartitions) {
      channelManager
          .getChannel(tp)
          .map(TopicPartitionChannel::getOffsetSafeToCommitWithoutStatus)
          .filter(offset -> offset != NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE)
          .ifPresent(offset -> initializingOffsets.put(tp, offset));
    }
    if (!initializingPartitions.isEmpty()) {
      LOGGER.info(
          "Skipping status fetch for {}/{} partitions that are currently being initialized: {},"
              + " reporting safe offsets {}",
          initializingPartitions.size(),
          partitions.size(),
          initializingPartitions,
          initializingOffsets);
    }

    Set<TopicPartition> partitionsToFetchOffsetsFor =
        partitions.stream()
            .filter(tp -> !initializingPartitions.contains(tp))
            .collect(Collectors.toSet());

    Map<TopicPartition, Long> result =
        new HashMap<>(
            batchOffsetFetcher.getCommittedOffsets(
                partitionsToFetchOffsetsFor, channelManager::getChannel));
    result.putAll(initializingOffsets);
    return result;
  }

  @Override
  public int getPartitionCount() {
    return channelManager.getPartitionChannels().size();
  }

  @Override
  public void closeAll() {
    inflightPausedPartitions.clear();
    channelManager.closeAll();
  }

  /**
   * This function is called during rebalance.
   *
   * <p>All the channels are closed. The client is still active. Upon rebalance, (inside {@link
   * com.snowflake.kafka.connector.SnowflakeSinkTask#open(Collection)} we will reopen the channel.
   *
   * <p>We will wipe the cache partitionsToChannel so that in {@link
   * com.snowflake.kafka.connector.SnowflakeSinkTask#open(Collection)} we reinstantiate and fetch
   * offsetToken
   *
   * @param partitions a list of topic partition
   */
  @Override
  public void close(Collection<TopicPartition> partitions) {
    // Kafka Connect keeps a paused partition paused when a rebalance assigns it again. Resume the
    // revoked partitions this task paused while they are still assigned, then forget them.
    Set<TopicPartition> toResume = new HashSet<>(inflightPausedPartitions);
    toResume.retainAll(partitions);
    inflightPausedPartitions.removeAll(partitions);
    toResume.retainAll(sinkTaskContext.assignment());
    if (!toResume.isEmpty()) {
      sinkTaskContext.resume(toResume.toArray(new TopicPartition[0]));
    }
    channelManager.close(partitions);
  }

  @Override
  public void stop() {
    LOGGER.info(
        "Stopping SnowflakeSinkServiceV2 for connector: {}, task: {}",
        this.connectorName,
        taskConfig.getTaskId());

    channelManager.waitForAllChannelsToCommitData();

    // Release all streaming clients used by this service.
    // Clients will only be closed if no other tasks are using them.
    StreamingClientPools.closeTaskClients(connectorName, taskConfig.getTaskId());

    // Release this task's claim on the shared thread pool.
    // The pool is shut down when the last task for this connector unregisters.
    ThreadPools.closeForTask(connectorName);
  }

  /* Undefined */
  @Override
  public boolean isClosed() {
    return false;
  }

  @Override
  public Map<String, TopicPartitionChannel> getPartitionChannels() {
    return channelManager.getPartitionChannels();
  }

  @Override
  public Optional<MetricRegistry> getMetricRegistry(String partitionChannelKey) {
    if (channelManager.getChannel(partitionChannelKey).isEmpty()) {
      return Optional.empty();
    }
    return metricsJmxReporter.map(MetricsJmxReporter::getMetricRegistry);
  }

  /** Blocks until all partition channels have finished initialization. */
  @Override
  public void awaitInitialization() {
    channelManager.awaitAllPartitions();
  }

  @VisibleForTesting
  PartitionChannelManager getChannelManager() {
    return channelManager;
  }
}
