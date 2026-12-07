package com.snowflake.kafka.connector.internal.streaming.v2;

import static com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams.SNOWFLAKE_SSV1_OFFSET_MIGRATION;
import static com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams.SNOWFLAKE_SSV1_OFFSET_MIGRATION_INCLUDE_CONNECTOR_NAME;
import static com.snowflake.kafka.connector.internal.SnowflakeErrors.ERROR_5027;
import static com.snowflake.kafka.connector.internal.SnowflakeErrors.ERROR_5028;
import static com.snowflake.kafka.connector.internal.SnowflakeErrors.ERROR_5030;

import com.google.common.annotations.VisibleForTesting;
import com.snowflake.ingest.streaming.ChannelStatus;
import com.snowflake.ingest.streaming.OpenChannelResult;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestChannel;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.kafka.connector.config.SinkTaskConfig;
import com.snowflake.kafka.connector.config.SnowflakeValidation;
import com.snowflake.kafka.connector.internal.DescribeTableRow;
import com.snowflake.kafka.connector.internal.KCLogger;
import com.snowflake.kafka.connector.internal.SnowflakeConnectionService;
import com.snowflake.kafka.connector.internal.SnowflakeKafkaConnectorException;
import com.snowflake.kafka.connector.internal.metrics.TaskMetrics;
import com.snowflake.kafka.connector.internal.schemaevolution.SchemaEvolutionTargetItems;
import com.snowflake.kafka.connector.internal.schemaevolution.SnowflakeSchemaEvolutionService;
import com.snowflake.kafka.connector.internal.schemaevolution.ValidationResultMapper;
import com.snowflake.kafka.connector.internal.streaming.StreamingErrorHandler;
import com.snowflake.kafka.connector.internal.streaming.channel.InflightUsage;
import com.snowflake.kafka.connector.internal.streaming.channel.TopicPartitionChannel;
import com.snowflake.kafka.connector.internal.streaming.telemetry.SnowflakeTelemetryChannelCreation;
import com.snowflake.kafka.connector.internal.streaming.telemetry.SnowflakeTelemetryChannelStatus;
import com.snowflake.kafka.connector.internal.streaming.telemetry.SnowflakeTelemetrySsv1Migration;
import com.snowflake.kafka.connector.internal.streaming.v2.channel.PartitionOffsetTracker;
import com.snowflake.kafka.connector.internal.streaming.v2.evolveschema.PipeSchemaEvolver;
import com.snowflake.kafka.connector.internal.streaming.v2.migration.Ssv1MigrationMode;
import com.snowflake.kafka.connector.internal.streaming.v2.migration.Ssv1MigrationResponse;
import com.snowflake.kafka.connector.internal.telemetry.SnowflakeTelemetryService;
import com.snowflake.kafka.connector.internal.validation.ColumnSchema;
import com.snowflake.kafka.connector.internal.validation.RowValidator;
import com.snowflake.kafka.connector.internal.validation.ValidationResult;
import com.snowflake.kafka.connector.records.SnowflakeSinkRecord;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;

public class SnowpipeStreamingPartitionChannel implements TopicPartitionChannel {
  private static final KCLogger LOGGER =
      new KCLogger(SnowpipeStreamingPartitionChannel.class.getName());

  private volatile CompletableFuture<SnowflakeStreamingIngestChannel> channel;
  private final AtomicBoolean cancelled = new AtomicBoolean(false);

  private final PartitionOffsetTracker offsetTracker;

  // Tracks the initial error count when the channel was opened.
  // Used to detect NEW errors (current error count > initial error count) since error counts
  // are cumulative and don't reset when a channel is reopened.
  private long initialErrorCount = 0;

  /** Max consecutive channel recoveries before giving up and letting the task fail. */
  private static final int MAX_CONSECUTIVE_RECOVERIES = 5;

  /**
   * Consecutive recovery counter. Incremented each time the fallback reopens the channel, reset to
   * zero on every successful appendRow. If this reaches {@link #MAX_CONSECUTIVE_RECOVERIES} the
   * fallback re-throws to let the KC framework kill the task.
   */
  private int consecutiveRecoveryCount = 0;

  private final String channelName;

  private final SnowflakeTelemetryChannelStatus snowflakeTelemetryChannelStatus;

  private final SinkTaskConfig taskConfig;

  /**
   * Used to send telemetry to Snowflake. Currently, TelemetryClient created from a Snowflake
   * Connection Object, i.e. not a session-less Client
   */
  private final SnowflakeTelemetryService telemetryService;

  private final String pipeName;

  private volatile SnowflakeStreamingIngestClient streamingClient;

  /** Reads the inflight usage of the SDK channel instance. */
  @VisibleForTesting
  ChannelInflightMetrics.InflightReader inflightReader = ChannelInflightMetrics.SDK_READER;

  private final ClientRecreator clientRecreator;
  private final ExecutorService openChannelIoExecutor;

  private final StreamingErrorHandler streamingErrorHandler;

  private final TaskMetrics taskMetrics;

  // SSv1 offset migration
  private final Optional<String> ssv1ChannelName;

  // Client-side validation fields
  private final SnowflakeConnectionService conn;
  private final String tableName;
  private volatile RowValidator rowValidator;
  private volatile SnowflakeSchemaEvolutionService schemaEvolutionService;
  private volatile Map<String, ColumnSchema> tableSchema;
  private final boolean shouldEvolveSchema;

  // Server-side validation: evolves the pipe's table to each new record value schema.
  private final Optional<PipeSchemaEvolver> pipeSchemaEvolver;

  // Whether the target table's RECORD_METADATA is a structured OBJECT (vs FDN/v3 VARIANT).
  // Injected at construction time (after the table has been created/verified in startPartitions)
  // so it is cheap to query per-record. We probe the ACTUAL table rather than trusting
  // table.type, because the config only governs auto-creation: an existing table may differ
  // (e.g. table.type=none targeting a pre-existing Iceberg v2 table).
  private final boolean recordMetadataIsStructuredObject;

  /**
   * @param pipeSchemaEvolver when present, each new record value schema is sent to the SDK's {@code
   *     evolveSchema} before the record is appended
   */
  public SnowpipeStreamingPartitionChannel(
      String tableName,
      String channelName,
      String pipeName,
      SnowflakeStreamingIngestClient streamingClient,
      ClientRecreator clientRecreator,
      ExecutorService openChannelIoExecutor,
      SnowflakeTelemetryService telemetryService,
      SnowflakeTelemetryChannelStatus snowflakeTelemetryChannelStatus,
      PartitionOffsetTracker offsetTracker,
      SinkTaskConfig taskConfig,
      StreamingErrorHandler streamingErrorHandler,
      TaskMetrics taskMetrics,
      boolean shouldEvolveSchema,
      boolean isRecordMetadataStructuredObject,
      SnowflakeConnectionService conn,
      Optional<String> ssv1ChannelName,
      Optional<PipeSchemaEvolver> pipeSchemaEvolver) {
    this.channelName = channelName;
    this.pipeName = pipeName;
    this.streamingClient = streamingClient;
    this.clientRecreator = clientRecreator;
    this.openChannelIoExecutor = openChannelIoExecutor;
    this.taskConfig = taskConfig;
    this.streamingErrorHandler = streamingErrorHandler;
    this.taskMetrics = taskMetrics;
    this.telemetryService = telemetryService;
    this.snowflakeTelemetryChannelStatus = snowflakeTelemetryChannelStatus;
    this.offsetTracker = offsetTracker;
    this.shouldEvolveSchema = shouldEvolveSchema;
    this.recordMetadataIsStructuredObject = isRecordMetadataStructuredObject;
    this.conn = conn;
    this.tableName = tableName;
    this.ssv1ChannelName = ssv1ChannelName;
    this.pipeSchemaEvolver = pipeSchemaEvolver;

    LOGGER.info(
        "Initializing SnowpipeStreamingPartitionChannel channel: {}, pipe: {}",
        channelName,
        pipeName);

    this.channel =
        CompletableFuture.supplyAsync(
            () -> {
              OpenChannelResult openChannelResult = openChannelWithClientRecovery(channelName);
              long offsetRecoveredFromSnowflake = parseOrMigrateOffsetToken(openChannelResult);
              // If this channel was cancelled (e.g. the partition was revoked during a rebalance)
              // while the open was in-flight, skip the offset reset. Otherwise
              // initializeFromSnowflake fires onOffsetReset, which re-enqueues a pending offset
              // reset for a partition the task no longer owns; that reset is later applied via
              // sinkTaskContext.offset() and seeks a revoked partition (SNOW-3647384). The channel
              // is still returned so closeChannelAsync can close it.
              if (cancelled.get()) {
                LOGGER.info(
                    "Channel {} was cancelled during open; skipping offset reset to avoid rewinding"
                        + " a revoked partition",
                    channelName);
              } else {
                offsetTracker.initializeFromSnowflake(offsetRecoveredFromSnowflake);
              }
              return openChannelResult.getChannel();
            },
            openChannelIoExecutor);

    if (taskConfig.getValidation() == SnowflakeValidation.CLIENT_SIDE) {
      initializeValidation();
    } else {
      LOGGER.info("Client-side validation disabled for channel {}", channelName);
    }

    this.telemetryService.reportKafkaPartitionStart(
        new SnowflakeTelemetryChannelCreation(tableName, channelName, System.currentTimeMillis()));
  }

  @Override
  public boolean insertRecord(SinkRecord kafkaSinkRecord) {
    if (offsetTracker.shouldProcess(kafkaSinkRecord.kafkaOffset())) {
      return transformAndSend(kafkaSinkRecord);
    }
    return true;
  }

  private boolean transformAndSend(SinkRecord kafkaSinkRecord) {
    try {
      final long kafkaOffset = kafkaSinkRecord.kafkaOffset();
      final SnowflakeSinkRecord record =
          SnowflakeSinkRecord.from(
              kafkaSinkRecord,
              taskConfig.getMetadataConfig(),
              taskConfig.isEnableSchematization(),
              taskConfig.isEnableColumnIdentifierNormalization());

      if (record.isBroken()) {
        LOGGER.debug("Broken record offset:{}, topic:{}", kafkaOffset, kafkaSinkRecord.topic());
        streamingErrorHandler.handleError(record.getBrokenReason(), kafkaSinkRecord);
        // If we reach here, the error was tolerated (errors.tolerance=all)
        snowflakeTelemetryChannelStatus.incErrorToleratedCount();
      } else {
        // If we reach here, it means we should ingest a record (possibly empty for tombstones)
        final Map<String, Object> row =
            record.getContentWithMetadata(
                taskConfig.getMetadataConfig().shouldIncludeAllMetadata(),
                recordMetadataIsStructuredObject);
        if (!row.isEmpty()) {
          if (pipeSchemaEvolver.isPresent() && kafkaSinkRecord.value() != null) {
            EvolveSchemaStep step = evolveSchema(kafkaSinkRecord, record);
            if (step == EvolveSchemaStep.REDELIVER) {
              // processedOffset is not advanced, and the caller rewinds Kafka to this record.
              return false;
            }
            if (step == EvolveSchemaStep.SKIP) {
              offsetTracker.recordProcessed(kafkaOffset);
              return true;
            }
          }
          if (taskConfig.getValidation() == SnowflakeValidation.CLIENT_SIDE
              && rowValidator != null) {
            ValidationResult validationResult = rowValidator.validateRow(row);

            if (!validationResult.isValid()) {
              if (validationResult.hasStructuralError()) {
                handleStructuralError(validationResult, kafkaSinkRecord, record, row);
              } else {
                handleValidationError(validationResult, kafkaSinkRecord);
              }
              offsetTracker.recordProcessed(kafkaOffset);
              return true;
            }
          }

          if (!insertRowWithFallback(row, kafkaOffset)) {
            // Fallback fired: the record was NOT inserted, and the fallback's recovery
            // logic already reset processedOffset + rewound Kafka. Do NOT call
            // recordProcessed() here — that would advance processedOffset past the
            // recovery point and cause replayed offsets to be skipped. See SNOW-3344243.
            return false;
          }
        }
      }
      // Always update processedOffset after processing, even for broken records
      offsetTracker.recordProcessed(kafkaOffset);
      return true;
    } catch (BackpressureException ex) {
      snowflakeTelemetryChannelStatus.incBackpressureRetryCount();
      throw ex;
    }
  }

  /** What to do with a record after the evolve-schema call for its schema. */
  private enum EvolveSchemaStep {
    APPEND,
    /** The record went to the error handler and is not appended. */
    SKIP,
    /** The call failed transiently; the record is left for Kafka to redeliver. */
    REDELIVER
  }

  /**
   * Evolves the pipe's table to {@code record}'s schema. A request Snowflake declines ({@code
   * SfApiUserError}: an invalid schema, schema evolution off on the table, or a missing privilege)
   * sends the record to the error handler, except for a pipe that doesn't support evolve-schema,
   * whose records are appended as they are. A pipe, table, or channel Snowflake can't find, or a
   * client-invalid error, reopens the channel and redelivers the record; the reopen recreates the
   * client and what the connector creates. Exhausted retries leave the record for redelivery and
   * pause calls for the task's other channels, so a Snowflake outage costs one blocking call per
   * pause; the {@link PipeSchemaEvolver#MAX_CONSECUTIVE_RETRIES_EXHAUSTED}th in a row fails the
   * task. Any other failure fails the task.
   */
  private EvolveSchemaStep evolveSchema(SinkRecord kafkaSinkRecord, SnowflakeSinkRecord record) {
    try {
      // Wait for an open or reopen in flight, which may replace the client, as appendRow does.
      getChannel();
      PipeSchemaEvolver.Result result =
          pipeSchemaEvolver
              .get()
              .evolveIfNeeded(
                  streamingClient,
                  pipeName,
                  channelName,
                  kafkaSinkRecord.kafkaOffset(),
                  kafkaSinkRecord.valueSchema(),
                  record.getSchema());
      if (result == PipeSchemaEvolver.Result.PAUSED) {
        // An earlier call ran out of retries; leave the record for redelivery without a call.
        snowflakeTelemetryChannelStatus.incEvolveSchemaRedeliveredCount();
        return EvolveSchemaStep.REDELIVER;
      }
      if (result == PipeSchemaEvolver.Result.EVOLVED) {
        snowflakeTelemetryChannelStatus.incEvolveSchemaCallCount();
      } else if (result == PipeSchemaEvolver.Result.NOT_ENABLED) {
        snowflakeTelemetryChannelStatus.incEvolveSchemaNotEnabledCount();
      }
      return EvolveSchemaStep.APPEND;
    } catch (SFException e) {
      if (ClientRecreationException.isClientInvalidError(e)) {
        // Like a client-invalid appendRow: reopening recreates the client and rewinds Kafka.
        recoverChannel(e, "EVOLVE_SCHEMA_CLIENT_INVALID");
        return EvolveSchemaStep.REDELIVER;
      }
      if (PipeSchemaEvolver.HTTP_RETRIES_EXHAUSTED_ERROR.equals(e.getErrorCodeName())) {
        int exhausted = pipeSchemaEvolver.get().consecutiveRetriesExhausted();
        if (exhausted >= PipeSchemaEvolver.MAX_CONSECUTIVE_RETRIES_EXHAUSTED) {
          throw new ConnectException(
              String.format(
                  "Channel %s: evolve-schema calls ran out of retries %d times in a row",
                  channelName, exhausted),
              e);
        }
        LOGGER.warn(
            "Evolve-schema failed transiently for channel {} at offset {} ({}/{}); the record will"
                + " be redelivered, and calls for new schemas pause: {}",
            channelName,
            kafkaSinkRecord.kafkaOffset(),
            exhausted,
            PipeSchemaEvolver.MAX_CONSECUTIVE_RETRIES_EXHAUSTED,
            e.getMessage());
        snowflakeTelemetryChannelStatus.incEvolveSchemaRedeliveredCount();
        return EvolveSchemaStep.REDELIVER;
      }
      if (PipeSchemaEvolver.isNotFound(e)) {
        // Records that never reach appendRow wouldn't trigger the reopen that recreates the table
        // or pipe, so reopen here and redeliver.
        LOGGER.warn(
            "Evolve-schema found no pipe, table, or channel for channel {} at offset {} ({}); the"
                + " channel reopens and the record will be redelivered: {}",
            channelName,
            kafkaSinkRecord.kafkaOffset(),
            e.getSnowflakeErrorCode(),
            e.getMessage());
        recoverChannel(e, "EVOLVE_SCHEMA_NOT_FOUND");
        snowflakeTelemetryChannelStatus.incEvolveSchemaRedeliveredCount();
        return EvolveSchemaStep.REDELIVER;
      }
      if (PipeSchemaEvolver.SF_API_USER_ERROR.equals(e.getErrorCodeName())) {
        LOGGER.warn(
            "Evolve-schema declined for channel {} at offset {} ({}): {}",
            channelName,
            kafkaSinkRecord.kafkaOffset(),
            e.getSnowflakeErrorCode(),
            e.getMessage());
        snowflakeTelemetryChannelStatus.incEvolveSchemaRejectedCount();
        streamingErrorHandler.handleError(e, kafkaSinkRecord);
        // If we reach here, the error was tolerated (errors.tolerance=all)
        snowflakeTelemetryChannelStatus.incErrorToleratedCount();
        return EvolveSchemaStep.SKIP;
      }
      throw e;
    }
  }

  @Override
  public CompletableFuture<Void> waitForLastProcessedRecordCommitted() {
    if (offsetTracker.getLastAppendRowsOffset() == NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE) {
      return CompletableFuture.completedFuture(null);
    }

    return CompletableFuture.runAsync(
        () -> {
          LOGGER.info("Starting flush for channel: {}", this.channelName);
          final long flushStartNanos = System.nanoTime();

          try {
            streamingClient.initiateFlush();
          } catch (SFException e) {
            if (ClientRecreationException.isClientInvalidError(e)) {
              LOGGER.warn(
                  "Skipping flush for channel {}: client is invalid ({}). "
                      + "Uncommitted data will be replayed on task restart.",
                  this.channelName,
                  e.getErrorCodeName());
              return;
            }
            throw e;
          }

          final long targetOffset = offsetTracker.getLastAppendRowsOffset();
          WaitForLastOffsetCommittedPolicy.getPolicy(
              () -> {
                long offsetCommittedToBackend = fetchLatestCommittedOffsetFromSnowflake();
                if (offsetCommittedToBackend == targetOffset) {
                  return true;
                }
                throw ERROR_5027.getException();
              });

          final long flushNanos = System.nanoTime() - flushStartNanos;
          taskMetrics.recordFlushDuration(flushNanos);
          LOGGER.info(
              "Completed flush for channel: {} in {} ms",
              this.channelName,
              flushNanos / 1_000_000L);
        });
  }

  /**
   * Appends a row to the channel, reopening it on non-retryable {@link SFException}.
   *
   * <p>We have deliberately not performed retries on insertRows because it might slow down overall
   * ingestion and introduce lags in committing offsets to Kafka.
   *
   * <p>Note that insertRows API does perform channel validation which might throw SFException if
   * channel is invalidated.
   *
   * @return true if the record was inserted successfully, false if recovery was triggered (record
   *     was NOT inserted). When this returns false, callers must NOT advance processedOffset — the
   *     recovery logic has already reset offset state.
   */
  private boolean insertRowWithFallback(Map<String, Object> row, long offset) {
    try {
      LOGGER.trace("Inserting transformed record: {}, offset: {}", row, offset);
      getChannel().appendRow(row, Long.toString(offset));
      offsetTracker.recordAppended(offset);
      taskMetrics.markRecordsAppended(1);
      consecutiveRecoveryCount = 0;
      return true;
    } catch (SFException e) {
      LOGGER.warn(
          "Failed to invoke appendRow API for channel: {}. Exception: {}", this.channelName, e);

      if (BackpressureException.isRetryableError(e)) {
        throw new BackpressureException(e);
      }

      handleNonRetryableAppendRowFailure(e);
      return false;
    }
  }

  /**
   * Handles a non-retryable {@link SFException} from appendRow by reopening the channel after a
   * short delay with jitter. Throws {@link ConnectException} if the circuit breaker ({@link
   * #MAX_CONSECUTIVE_RECOVERIES}) has been exceeded, which causes Kafka Connect to fail the task.
   *
   * <p>This circuit breaker only covers channel-side failures. Patience for SDK client recreation
   * (pipe failover, HTTP 410, {@code SfApiNotFoundError} on client build) lives in {@link
   * com.snowflake.kafka.connector.internal.streaming.v2.client.StreamingClientPools#recreateClient}
   * — its Failsafe retry policy absorbs multi-minute windows of those errors, so this loop does not
   * need its own large budget.
   */
  private void handleNonRetryableAppendRowFailure(SFException cause) {
    recoverChannel(cause, "APPEND_ROW_FALLBACK");
    snowflakeTelemetryChannelStatus.incAppendRowFallbackCount();
  }

  /**
   * Reopens the channel after a short delay with jitter, for {@link
   * #handleNonRetryableAppendRowFailure} and client-invalid evolve-schema errors. Both count toward
   * {@link #MAX_CONSECUTIVE_RECOVERIES}.
   *
   * @param cause the error that triggered recovery
   * @param reason reason for the recovery, used for logging
   * @throws ConnectException if the circuit breaker has been exceeded
   */
  private void recoverChannel(SFException cause, String reason) {
    consecutiveRecoveryCount++;
    if (consecutiveRecoveryCount > MAX_CONSECUTIVE_RECOVERIES) {
      LOGGER.error(
          "Channel {} exceeded max consecutive recoveries ({}), giving up",
          this.channelName,
          MAX_CONSECUTIVE_RECOVERIES);
      throw new ConnectException(
          String.format(
              "Channel %s failed after %d consecutive recovery attempts",
              this.channelName, MAX_CONSECUTIVE_RECOVERIES),
          cause);
    }

    final long recoveryDelayMs = 500;
    final long recoveryJitterMaxMs = 200;
    long delayMs = recoveryDelayMs + (long) (Math.random() * recoveryJitterMaxMs);
    LOGGER.info("Delaying channel recovery by {}ms for channel: {}", delayMs, this.channelName);
    try {
      Thread.sleep(delayMs);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }

    LOGGER.warn(
        "Channel {} recovery attempt {}/{}",
        this.channelName,
        consecutiveRecoveryCount,
        MAX_CONSECUTIVE_RECOVERIES);
    reopenChannel(reason);
  }

  private static void closeChannelWithoutFlushing(SnowflakeStreamingIngestChannel channel) {
    try {
      channel.close(false /* waitForFlush */, Duration.ZERO);
    } catch (TimeoutException e) {
      // This should never happen since we are not waiting for the channel to flush.
      throw new RuntimeException(
          String.format("Error closing channel %s: %s", channel.getChannelName(), e.getMessage()));
    }
  }

  /**
   * Fallback function to be executed when either of insertRows API or getOffsetToken sends
   * SFException.
   *
   * <p>Or, in other words, if streaming channel is invalidated, we will reopen the channel and
   * reset the kafka offset to last committed offset in Snowflake.
   *
   * <p>If a valid offset is found from snowflake, we will reset the topicPartition with
   * (offsetReturnedFromSnowflake + 1).
   *
   * <p>Client recreation (for client-invalid errors like HTTP 410 pipe failover) is handled
   * transparently by {@link #openChannelWithClientRecovery}, so callers no longer need to decide
   * whether to swap the SDK client first.
   *
   * @param reason reason for the channel recovery, used for logging
   */
  private void reopenChannel(final String reason) {
    LOGGER.warn("{} Channel {} recovery initiated", reason, this.channelName);

    if (this.snowflakeTelemetryChannelStatus != null) {
      this.snowflakeTelemetryChannelStatus.incRecoveryCount();
    }
    // The table may have been dropped and recreated, so evolve it again for each schema.
    pipeSchemaEvolver.ifPresent(evolver -> evolver.forgetPipe(pipeName));

    this.channel =
        this.channel
            // Close old channel before reopening a new one. We don't want to wait for the channel
            // to flush since it will be reopened right away and the in-progress data will be lost.
            .thenAccept(
                oldChannel -> {
                  if (!oldChannel.isClosed()) {
                    LOGGER.info(
                        "{} Channel {} is not closed before reopening", reason, this.channelName);
                    closeChannelWithoutFlushing(oldChannel);
                  }
                })
            // If the previous init failed, there is no old channel to close.
            .exceptionally(
                initFailure -> {
                  LOGGER.warn(
                      "{} Channel {} had a failed initialization, skipping close: {}",
                      reason,
                      this.channelName,
                      initFailure.getMessage());
                  return null;
                })
            .thenApply(
                ignored -> {
                  OpenChannelResult openChannelResult = openChannelWithClientRecovery(channelName);
                  final long offsetRecoveredFromSnowflake =
                      parseOrMigrateOffsetToken(openChannelResult);

                  if (offsetRecoveredFromSnowflake == NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE) {
                    LOGGER.info(
                        "{} Channel {} has no offset token. Will use consumer group offset,"
                            + " currently {}",
                        reason,
                        this.channelName,
                        offsetTracker.consumerGroupOffsetRef().get());
                  }

                  // Symmetric to the constructor open path: if the partition was revoked (channel
                  // cancelled) while this recovery open was in-flight, skip the offset reset.
                  // The channel is still returned so it can be closed.
                  if (cancelled.get()) {
                    LOGGER.info(
                        "{} Channel {} was cancelled during recovery; skipping offset reset to"
                            + " avoid rewinding a revoked partition",
                        reason,
                        this.channelName);
                  } else {
                    offsetTracker.resetAfterRecovery(offsetRecoveredFromSnowflake);
                  }

                  LOGGER.info(
                      "{} Channel {} recovery complete, offsetRecoveredFromSnowflake={}",
                      reason,
                      this.channelName,
                      offsetRecoveredFromSnowflake);

                  return openChannelResult.getChannel();
                });
  }

  /**
   * Parses the SSv2 offset from the open-channel result, and if SSv2 has no committed offset yet,
   * attempts SSv1 offset migration based on the configured {@link Ssv1MigrationMode}.
   *
   * <p>Used by both the initial channel open (constructor) and {@link #reopenChannel} so that
   * migration behavior is consistent regardless of whether the first open succeeded or failed.
   */
  private long parseOrMigrateOffsetToken(OpenChannelResult openChannelResult) {
    final long ssv2Offset =
        parseOffsetToken(
            openChannelResult.getChannelStatus().getLatestCommittedOffsetToken(), channelName);
    LOGGER.info("Channel {} has SSv2 offset token {}", channelName, ssv2Offset);

    long effectiveOffset = ssv2Offset;

    // Only consult SSv1 when SSv2 has no committed offset yet (first-time migration).
    // Once SSv2 has its own offset, it is authoritative.
    if (ssv2Offset == NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE
        && taskConfig.getSsv1MigrationMode() != Ssv1MigrationMode.SKIP) {
      // migrateSsv1ChannelOffset calls SYSTEM$MIGRATE_SSV1_CHANNEL_OFFSET which:
      //   - returns ssv1ChannelFound=false if the SSv1 channel doesn't exist
      //   - returns ssv1ChannelFound=true, migratedOffset=null if found but no committed offset
      //   - returns ssv1ChannelFound=true, migratedOffset=N on success (also writes to SSv2 in FDB)
      //   - THROWS for SQL/network errors (must not silently proceed --
      //     falling through to consumer group offset could cause duplicates)
      String ssv1Channel =
          ssv1ChannelName.orElseThrow(
              () ->
                  new IllegalStateException(
                      "ssv1ChannelName must be present when migration mode is "
                          + taskConfig.getSsv1MigrationMode()));
      Ssv1MigrationResponse response =
          conn.migrateSsv1ChannelOffset(tableName, ssv1Channel, channelName, pipeName);
      Long migrated = response.getMigratedOffset();
      if (migrated != null) {
        effectiveOffset = migrated;
        LOGGER.info(
            "SSv2 channel {} has no offset yet, migrating SSv1 offset for {}: {}",
            channelName,
            ssv1Channel,
            effectiveOffset);
      } else if (!response.isSsv1ChannelFound()) {
        LOGGER.info("SSv1 channel {} not found for SSv2 channel {}", ssv1Channel, channelName);
      } else {
        LOGGER.info(
            "SSv1 channel {} exists but has no committed offset for SSv2 channel {}",
            ssv1Channel,
            channelName);
      }
      telemetryService.reportSsv1Migration(
          new SnowflakeTelemetrySsv1Migration(
              tableName, channelName, ssv1Channel, taskConfig.getSsv1MigrationMode(), response));
      if (!response.isSsv1ChannelFound()
          && taskConfig.getSsv1MigrationMode() == Ssv1MigrationMode.STRICT) {
        throw new ConnectException(
            "Snowpipe Streaming Classic channel "
                + ssv1Channel
                + " not found but the offset token migration mode is set to 'strict'. This can"
                + " happen if new topics are added after migrating from version 3 of the"
                + " connector or if an incorrect value is provided for "
                + SNOWFLAKE_SSV1_OFFSET_MIGRATION_INCLUDE_CONNECTOR_NAME
                + " or the connector name. Validate your settings or set "
                + SNOWFLAKE_SSV1_OFFSET_MIGRATION
                + " to 'best_effort' or 'skip' to fall through to the Kafka consumer group"
                + " offset.");
      }
    }

    return effectiveOffset;
  }

  /**
   * Parses an offset token string into a long value.
   *
   * @param offsetToken the offset token string (may be null)
   * @param channelNameForLogging used in error messages
   * @return the parsed long, or {@link
   *     TopicPartitionChannel#NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE} if null
   * @throws ConnectException if the token is non-null but not parsable as long
   */
  @VisibleForTesting
  static long parseOffsetToken(String offsetToken, String channelNameForLogging) {
    if (offsetToken == null) {
      return NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE;
    }
    try {
      return Long.parseLong(offsetToken);
    } catch (NumberFormatException ex) {
      LOGGER.error(
          "The offsetToken string does not contain a parsable long:{} for channel:{}",
          offsetToken,
          channelNameForLogging);
      throw new ConnectException(ex);
    }
  }

  /**
   * Returns the offset Token persisted into snowflake.
   *
   * <p>OffsetToken from Snowflake returns a String and we will convert it into long.
   *
   * <p>If it is not long parsable, we will throw {@link ConnectException}
   *
   * @return -1 if no offset is found in snowflake, else the long value of committedOffset in
   *     snowflake.
   */
  private long fetchLatestCommittedOffsetFromSnowflake() {
    return fetchLatestOffsetFromChannel(this.getChannel());
  }

  private static long fetchLatestOffsetFromChannel(SnowflakeStreamingIngestChannel channel) {
    String offsetToken = channel.getLatestCommittedOffsetToken();
    LOGGER.info(
        "Fetched offsetToken for channelName:{}, offset:{}", channel.getChannelName(), offsetToken);
    return parseOffsetToken(offsetToken, channel.getChannelName());
  }

  private void initializeValidation() {
    try {
      Optional<List<DescribeTableRow>> describeResult = conn.describeTable(tableName);
      if (!describeResult.isPresent()) {
        LOGGER.warn(
            "Table {} not found during validation initialization. "
                + "Client-side validation will be disabled for channel {}",
            tableName,
            channelName);
        this.snowflakeTelemetryChannelStatus.setValidationDisabled();
        return;
      }

      this.tableSchema = new HashMap<>();
      for (DescribeTableRow row : describeResult.get()) {
        ColumnSchema colSchema =
            ColumnSchema.fromDescribeTableFields(
                row.getColumn(),
                row.getType(),
                row.getNullable(),
                row.hasDefault(),
                row.isAutoincrement());
        this.tableSchema.put(row.getColumn(), colSchema);
      }

      RowValidator.validateSchema(this.tableSchema);

      this.rowValidator = new RowValidator(this.tableSchema, taskConfig.isNormalizeTimeEnabled());
      this.schemaEvolutionService = new SnowflakeSchemaEvolutionService(conn);

      LOGGER.info(
          "Client-side validation enabled for channel {}. Table {} has {} columns,"
              + " enableSchematization={}",
          channelName,
          tableName,
          this.tableSchema.size(),
          taskConfig.isEnableSchematization());
    } catch (Exception e) {
      LOGGER.warn(
          "Failed to initialize client-side validation for channel {}. "
              + "Validation will be disabled. Error: {}",
          channelName,
          e.getMessage());
      this.snowflakeTelemetryChannelStatus.setValidationDisabled();
      this.rowValidator = null;
    }
  }

  private void refreshTableSchema() {
    initializeValidation();
  }

  private void handleValidationError(
      ValidationResult result, SinkRecord originalRecordForReporting) {
    if (streamingErrorHandler.isLogErrors()) {
      LOGGER.warn(
          "Client-side validation failure [{}] channel={}, column={}, error={}, offset={}",
          result.getErrorType(),
          channelName,
          result.getColumnName(),
          result.getValueError(),
          originalRecordForReporting.kafkaOffset());
    }

    snowflakeTelemetryChannelStatus.incValidationFailureCount();

    String errorMsg =
        String.format(
            "Validation failed for column %s: %s", result.getColumnName(), result.getValueError());
    streamingErrorHandler.handleError(new DataException(errorMsg), originalRecordForReporting);
    snowflakeTelemetryChannelStatus.incErrorToleratedCount();
  }

  private void handleStructuralError(
      ValidationResult result,
      SinkRecord originalRecordForReporting,
      SnowflakeSinkRecord snowflakeRecord,
      Map<String, Object> row) {
    if (streamingErrorHandler.isLogErrors()) {
      LOGGER.warn(
          "Client-side structural validation failure [{}] channel={}, "
              + "hasSchemaEvolutionPermission={}, extraCols={}, missingNotNull={}, "
              + "nullNotNull={}, offset={}",
          result.getErrorType(),
          channelName,
          shouldEvolveSchema,
          result.getExtraColNames(),
          result.getMissingNotNullColNames(),
          result.getNullValueForNotNullColNames(),
          originalRecordForReporting.kafkaOffset());
    }

    if (!shouldEvolveSchema) {
      snowflakeTelemetryChannelStatus.incValidationFailureCount();

      String errorMsg =
          taskConfig.isValidationErrorTableNameEnabled()
              ? String.format(
                  "Structural validation error for table %s (schema evolution disabled):"
                      + " extraCols=%s, missingNotNull=%s",
                  tableName, result.getExtraColNames(), result.getMissingNotNullColNames())
              : String.format(
                  "Structural validation error (schema evolution disabled): extraCols=%s,"
                      + " missingNotNull=%s",
                  result.getExtraColNames(), result.getMissingNotNullColNames());
      LOGGER.info("Routing to DLQ for channel {}: {}", channelName, errorMsg);
      streamingErrorHandler.handleError(new DataException(errorMsg), originalRecordForReporting);
      snowflakeTelemetryChannelStatus.incErrorToleratedCount();
      return;
    }

    try {
      LOGGER.info("Attempting schema evolution for channel {}, table {}", channelName, tableName);
      SchemaEvolutionTargetItems items =
          ValidationResultMapper.mapToSchemaEvolutionItems(result, tableName);
      schemaEvolutionService.evolveSchemaIfNeeded(items, snowflakeRecord);

      refreshTableSchema();

      ValidationResult retryResult = result;
      if (rowValidator != null) {
        retryResult = rowValidator.validateRow(row);
        if (retryResult.isValid()) {
          insertRowWithFallback(row, originalRecordForReporting.kafkaOffset());
          return;
        }
      }

      snowflakeTelemetryChannelStatus.incValidationFailureCount();
      snowflakeTelemetryChannelStatus.incSchemaEvolutionFailureCount();

      String errorMsg =
          taskConfig.isValidationErrorTableNameEnabled()
              ? String.format(
                  "Schema mismatch after evolution attempt for table %s: extraCols=%s,"
                      + " missingNotNull=%s",
                  tableName,
                  retryResult.getExtraColNames(),
                  retryResult.getMissingNotNullColNames())
              : String.format(
                  "Schema mismatch after evolution attempt: extraCols=%s, missingNotNull=%s",
                  retryResult.getExtraColNames(), retryResult.getMissingNotNullColNames());
      streamingErrorHandler.handleError(new DataException(errorMsg), originalRecordForReporting);
      snowflakeTelemetryChannelStatus.incErrorToleratedCount();
    } catch (SnowflakeKafkaConnectorException e) {
      LOGGER.error("Schema evolution failed for table {}", tableName, e);
      throw e;
    }
  }

  /**
   * Open a channel for Table with given channel name and tableName.
   *
   * <p>Open channels happens at:
   *
   * <p>Constructor of TopicPartitionChannel -> which means we will wipe of all states and it will
   * call precomputeOffsetTokenForChannel
   *
   * <p>Failure handling which will call reopen, replace instance variable with new channel and call
   * offsetToken/insertRows.
   *
   * @return new channel which was fetched after open/reopen
   */
  /**
   * Opens a channel, recreating the SDK client once if the open fails with a client-invalid error.
   *
   * <p>This is the universal entry point for client recreation: every code path that needs a
   * working channel (initial open in the constructor, recovery open in {@link #reopenChannel})
   * funnels through here, so a stale {@code streamingClient} reference can never cause the channel
   * future to stay permanently failed. Without this, when the connector hits a recoverable
   * client-invalid error before {@code appendRow} ever runs (e.g. because {@code
   * SnowflakeSinkServiceV2.insert(SinkRecord)} short-circuits on {@code isChannelClosed} → {@code
   * startPartition} → {@code return false}), the appendRow-driven recovery loop is starved and the
   * task spins forever rebuilding broken channels.
   *
   * <p>Single-shot retry at this layer by design — the patience for transient pipe-failover windows
   * and {@code SfApiNotFoundError} while building the replacement client lives inside {@link
   * com.snowflake.kafka.connector.internal.streaming.v2.client.StreamingClientPools#recreateClient}
   * (multi-minute Failsafe budget with exponential backoff). If {@code recreate} still fails after
   * that budget, it throws and we translate to {@link ConnectException} so Kafka Connect fails the
   * task — at that point the fault is not transient.
   */
  private OpenChannelResult openChannelWithClientRecovery(final String channelName) {
    try {
      return openChannelForTable(channelName);
    } catch (SFException e) {
      if (!ClientRecreationException.isClientInvalidError(e)) {
        throw e;
      }
      LOGGER.warn(
          "Channel {} open failed with client-invalid error ({}); recreating client and retrying",
          channelName,
          e.getErrorCodeName());
      snowflakeTelemetryChannelStatus.incClientRecreationAttemptCount();
      try {
        this.streamingClient = clientRecreator.recreate(this.streamingClient);
      } catch (RuntimeException recreateFailure) {
        snowflakeTelemetryChannelStatus.incClientRecreationFailureCount();
        LOGGER.error(
            "Channel {} client recreation exhausted its retry budget; failing task",
            channelName,
            recreateFailure);
        throw new ConnectException(
            String.format(
                "Channel %s could not recreate the Snowpipe Streaming client."
                    + " Check Snowflake service health.",
                channelName),
            recreateFailure);
      }
      snowflakeTelemetryChannelStatus.incClientRecreationSuccessCount();
      return openChannelForTable(channelName);
    }
  }

  private OpenChannelResult openChannelForTable(final String channelName) {
    if (cancelled.get()) {
      throw new CancellationException("Channel " + channelName + " was cancelled before opening");
    }

    final OpenChannelResult result;
    try (TaskMetrics.TimingContext ignored = taskMetrics.timeChannelOpen()) {
      result = streamingClient.openChannel(channelName, null);
    }

    taskMetrics.incChannelOpenCount();

    final ChannelStatus channelStatus = result.getChannelStatus();
    if (channelStatus.getStatusCode().equals("SUCCESS")) {
      // Capture the initial error count - errors are cumulative and don't reset on channel reopen.
      // We only want to fail on NEW errors that occur after the channel was opened.
      this.initialErrorCount = channelStatus.getRowsErrorCount();
      LOGGER.info(
          "Successfully opened streaming channel: {}, initialErrorCount: {}",
          channelName,
          this.initialErrorCount);
      return result;
    } else {
      LOGGER.error(
          "Failed to open channel: {}, error code: {}", channelName, channelStatus.getStatusCode());
      throw ERROR_5028.getException(
          String.format(
              "Failed to open channel %s. Error code %s",
              channelName, channelStatus.getStatusCode()));
    }
  }

  @Override
  public CompletableFuture<Void> closeChannelAsync() {
    LOGGER.info("Closing streaming channel {}", this.channelName);
    cancelled.set(true);
    return channel
        .thenAccept(
            c -> {
              try {
                if (!c.isClosed()) {
                  closeChannelWithoutFlushing(c);
                }
                LOGGER.info("Successfully closed streaming channel {}", this.channelName);
              } catch (RuntimeException e) {
                tryRecoverFromCloseChannelError(e);
              } finally {
                this.telemetryService.reportKafkaPartitionUsage(
                    this.snowflakeTelemetryChannelStatus, true);
                this.snowflakeTelemetryChannelStatus.tryUnregisterChannelJMXMetrics();
              }
            })
        .exceptionally(
            e -> {
              Throwable cause = e.getCause() != null ? e.getCause() : e;
              if (cause instanceof java.util.concurrent.CancellationException) {
                LOGGER.info(
                    "Channel {} was cancelled before opening, nothing to close", this.channelName);
              } else {
                LOGGER.warn(
                    "Channel {} failed during initialization, skipping close: {}",
                    this.channelName,
                    cause.getMessage());
              }
              this.snowflakeTelemetryChannelStatus.tryUnregisterChannelJMXMetrics();
              return null;
            });
  }

  private void tryRecoverFromCloseChannelError(RuntimeException e) {
    String errMsg =
        String.format(
            "Failure closing streaming channel %s, error: %s", this.channelName, e.getMessage());
    this.telemetryService.reportKafkaConnectFatalError(
        errMsg, this.channelName, this.tableName, this.pipeName);

    // Only SFExceptions are swallowed.
    // If a channel-related error occurs, it shouldn't fail a connector task.
    // The channel is going to be reopened after a rebalance, so the failed channel
    // will be invalidated anyway.
    if (e instanceof SFException) {
      LOGGER.warn(
          "Encountered {} when closing streaming channel {}: {}. Stack trace: {}",
          e.getClass(),
          this.channelName,
          e.getMessage(),
          Arrays.toString(e.getStackTrace()));
    } else {
      throw e;
    }
  }

  @Override
  public boolean isInitializing() {
    return !channel.isDone();
  }

  @Override
  public void awaitInitialization() {
    channel.join();
  }

  @Override
  public boolean isChannelClosed() {
    try {
      return this.getChannel().isClosed();
    } catch (ConnectException e) {
      // Terminal failure (e.g. client recreation exhausted its retry budget). Propagate so
      // SnowflakeSinkServiceV2.insert surfaces it to Kafka Connect rather than silently rebuilding
      // the SSPC, which would otherwise hot-spin on the same fault.
      throw e;
    } catch (RuntimeException e) {
      // Transient init failure — treat as closed so the next put() triggers a fresh startPartition.
      LOGGER.warn(
          "Channel {} failed to initialize, treating as closed: {}", channelName, e.getMessage());
      return true;
    }
  }

  @Override
  public void triggerReopenForInvalidClient() {
    // A reopen already in flight (channel future not yet completed) recreates the client and
    // resets the offset on its own, so don't pile a second reopen on top of it. Each subsequent
    // preCommit will re-evaluate this and retry if the client is still invalid once the in-flight
    // reopen settles.
    if (isInitializing()) {
      LOGGER.info(
          "Channel {} reopen already in progress; skipping preCommit-triggered recovery",
          channelName);
      return;
    }
    LOGGER.warn(
        "Channel {} client detected invalid during offset fetch; triggering recovery so the"
            + " client is recreated even though no new records are arriving",
        channelName);
    reopenChannel("PRECOMMIT_CLIENT_INVALID");
  }

  @Override
  public String getChannelNameFormatV1() {
    return getChannel().getFullyQualifiedChannelName();
  }

  @Override
  public String getChannelName() {
    return channelName;
  }

  /**
   * Reads the SDK channel's inflight rows and bytes. A channel that is still opening, failed to
   * open, or was closed by this connector has nothing to report and returns {@link
   * InflightUsage#NONE}. So does a read that fails because the SDK channel or its client closed, or
   * the channel reopened, during the read.
   *
   * @throws InflightUsageUnavailableException if a read fails while the channel and its client are
   *     open
   */
  @Override
  public InflightUsage getInflightUsage() {
    CompletableFuture<SnowflakeStreamingIngestChannel> future = this.channel;
    if (cancelled.get() || !future.isDone() || future.isCompletedExceptionally()) {
      return InflightUsage.NONE;
    }
    SnowflakeStreamingIngestChannel sdkChannel = future.join();
    try {
      InflightUsage usage = inflightReader.read(sdkChannel);
      // A negative count would offset other channels and lift the cap.
      if (usage.getRows() < 0 || usage.getBytes() < 0) {
        throw new IllegalStateException("negative inflight usage: " + usage);
      }
      return usage;
    } catch (IllegalStateException | SFException e) {
      if (cancelled.get()
          || this.channel != future
          || sdkChannel.isClosed()
          || this.streamingClient.isClosed()) {
        return InflightUsage.NONE;
      }
      throw new InflightUsageUnavailableException(
          "Failed to read the inflight usage of open channel " + channelName, e);
    }
  }

  /**
   * Blocks until the channel initialization future completes and returns the underlying SDK
   * channel.
   *
   * <p><b>Warning:</b> Do not call this from the channel construction future body (the lambda
   * passed to {@code CompletableFuture.supplyAsync} in the constructor). That future is what
   * populates {@code this.channel}; calling {@code join()} on it from within itself will deadlock.
   */
  @VisibleForTesting
  public SnowflakeStreamingIngestChannel getChannel() {
    try {
      return this.channel.join();
    } catch (CompletionException e) {
      if (e.getCause() instanceof RuntimeException) {
        throw (RuntimeException) e.getCause();
      }
      throw new RuntimeException(e.getCause());
    }
  }

  @Override
  @VisibleForTesting
  public SnowflakeTelemetryChannelStatus getSnowflakeTelemetryChannelStatus() {
    return this.snowflakeTelemetryChannelStatus;
  }

  @Override
  public void incRecoverySkipConflictCount() {
    this.snowflakeTelemetryChannelStatus.incRecoverySkipConflictCount();
  }

  @Override
  public void setLatestConsumerGroupOffset(long consumerOffset) {
    offsetTracker.setLatestConsumerGroupOffset(consumerOffset);
  }

  @Override
  public long getOffsetSafeToCommitWithoutStatus() {
    // The same offset resetAfterRecovery rewinds to when the reopened channel has no token.
    return offsetTracker.consumerGroupOffsetRef().get();
  }

  @Override
  public long processChannelStatus(final ChannelStatus status, final boolean tolerateErrors) {
    logChannelStatus(status);

    handleChannelErrors(status, tolerateErrors);

    this.snowflakeTelemetryChannelStatus.updateFromChannelStatus(status);

    long committedOffset =
        parseOffsetToken(status.getLatestCommittedOffsetToken(), this.channelName);
    offsetTracker.updatePersistedOffset(committedOffset);

    if (committedOffset == NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE) {
      return NO_OFFSET_TOKEN_REGISTERED_IN_SNOWFLAKE;
    }
    long offsetSafeToCommit = committedOffset + 1;
    setLatestConsumerGroupOffset(offsetSafeToCommit);
    return offsetSafeToCommit;
  }

  @Override
  public String getPipeName() {
    return pipeName;
  }

  private void logChannelStatus(final ChannelStatus status) {
    LOGGER.info(
        "Channel status for channel=[{}]: databaseName=[{}], schemaName=[{}], pipeName=[{}],"
            + " channelName=[{}], statusCode=[{}], latestCommittedOffsetToken=[{}],"
            + " createdOn=[{}], rowsInsertedCount=[{}], rowsParsedCount=[{}],"
            + " rowsErrorCount=[{}], lastErrorOffsetTokenUpperBound=[{}],"
            + " lastErrorMessage=[{}], lastErrorTimestamp=[{}],"
            + " serverAvgProcessingLatency=[{}], lastRefreshedOn=[{}]",
        this.channelName,
        status.getDatabaseName(),
        status.getSchemaName(),
        status.getPipeName(),
        status.getChannelName(),
        status.getStatusCode(),
        status.getLatestCommittedOffsetToken(),
        status.getCreatedOn(),
        status.getRowsInsertedCount(),
        status.getRowsParsedCount(),
        status.getRowsErrorCount(),
        status.getLastErrorOffsetTokenUpperBound(),
        status.getLastErrorMessage(),
        status.getLastErrorTimestamp(),
        status.getServerAvgProcessingLatency(),
        status.getLastRefreshedOn());
  }

  private void handleChannelErrors(final ChannelStatus status, final boolean tolerateErrors) {
    final long currentErrorCount = status.getRowsErrorCount();
    // Error counts are cumulative and don't reset when a channel is reopened.
    // Only fail if there are NEW errors that occurred after the channel was opened.
    final long newErrorCount = currentErrorCount - this.initialErrorCount;

    if (newErrorCount > 0) {
      final String errorMessage =
          String.format(
              "Channel [%s] has %d new errors (total: %d, initial: %d). Last error message: %s,"
                  + " last error timestamp: %s, last error offset token upper bound: %s",
              this.channelName,
              newErrorCount,
              currentErrorCount,
              this.initialErrorCount,
              status.getLastErrorMessage(),
              status.getLastErrorTimestamp(),
              status.getLastErrorOffsetTokenUpperBound());

      this.initialErrorCount = currentErrorCount;
      if (tolerateErrors) {
        LOGGER.warn(errorMessage);
      } else {
        this.telemetryService.reportKafkaConnectFatalError(
            errorMessage, this.channelName, this.tableName, this.pipeName);
        throw ERROR_5030.getException(errorMessage);
      }
    } else if (currentErrorCount > 0) {
      LOGGER.debug(
          "Channel [{}] has {} pre-existing errors from before connector startup (no new errors)",
          this.channelName,
          currentErrorCount);
    }
  }
}
