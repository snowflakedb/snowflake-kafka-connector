package com.snowflake.kafka.connector.internal.streaming.v2.evolveschema;

import com.google.common.annotations.VisibleForTesting;
import com.snowflake.ingest.streaming.EvolveSchemaResult;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.ingest.streaming.SchemaType;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import com.snowflake.kafka.connector.config.SinkTaskConfig;
import com.snowflake.kafka.connector.config.SnowflakeValidation;
import com.snowflake.kafka.connector.internal.KCLogger;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.apache.kafka.connect.data.Schema;

/**
 * Evolves each pipe's target table to the record value schemas a task sees. Calls the SDK's {@code
 * evolveSchema} once per distinct schema per pipe; shared by the task's partition channels, so
 * channels writing to the same pipe don't repeat the call.
 */
public class PipeSchemaEvolver {

  private static final KCLogger LOGGER = new KCLogger(PipeSchemaEvolver.class.getName());

  /** Schemas remembered per pipe; the set is cleared when it reaches this size. */
  static final int MAX_SCHEMAS_PER_PIPE = 100;

  /** How long the evolver stays off after Snowflake answers that evolve-schema is not enabled. */
  static final Duration NOT_ENABLED_RETRY_INTERVAL = Duration.ofMinutes(5);

  /** The SDK's error code name for a call whose retries for transient failures ran out. */
  public static final String HTTP_RETRIES_EXHAUSTED_ERROR = "HttpRetriesExhaustedError";

  /**
   * How long calls pause after one runs out of retries. A call can take about 165 seconds of SDK
   * retries, so channels each making their own call in one {@code put()} could add up past {@code
   * max.poll.interval.ms}. During the pause, a record whose schema needs a call is redelivered
   * without one.
   */
  public static final Duration RETRIES_EXHAUSTED_PAUSE = Duration.ofMinutes(1);

  /**
   * Max calls in a row, across the task's channels, that run out of retries before the task fails:
   * about 20 minutes of a Snowflake outage instead of stalling the partitions silently.
   */
  public static final int MAX_CONSECUTIVE_RETRIES_EXHAUSTED = 5;

  /** The SDK's error code name for Snowflake's 403 {@code ERR_EVOLVE_SCHEMA_NOT_ENABLED}. */
  static final String EVOLVE_SCHEMA_NOT_ENABLED = "EvolveSchemaNotEnabled";

  /** The SDK's error code name for a request Snowflake declined (its 400s and 404s). */
  public static final String SF_API_USER_ERROR = "SfApiUserError";

  /** Snowflake's code for a schema it can't parse or map to columns. */
  static final String ERR_EVOLVE_SCHEMA_INVALID_SCHEMA = "ERR_EVOLVE_SCHEMA_INVALID_SCHEMA";

  /**
   * Prefix of Snowflake's codes for a schema past a column limit (too many columns, a name too
   * long, a reserved name).
   */
  static final String ERR_CHANNEL_SCHEMA_EVOLUTION_PREFIX = "ERR_CHANNEL_SCHEMA_EVOLUTION_";

  /**
   * Snowflake's code for a pipe whose COPY doesn't load with {@code MATCH_BY_COLUMN_NAME}, for
   * example a user-defined pipe that selects its columns in a transformation. Such a pipe wouldn't
   * fill new columns.
   */
  static final String ERR_EVOLVE_SCHEMA_PIPE_NOT_SUPPORTED = "ERR_EVOLVE_SCHEMA_PIPE_NOT_SUPPORTED";

  /**
   * Snowflake's codes for a pipe, table, or channel it can't find. Reopening the channel recreates
   * what the connector creates, so these redeliver the record instead of failing it.
   */
  private static final Set<String> NOT_FOUND_CODES =
      Set.of(
          "ERR_PIPE_DOES_NOT_EXIST_OR_NOT_AUTHORIZED",
          "ERR_TABLE_DOES_NOT_EXIST_NOT_AUTHORIZED",
          "ERR_EVOLVE_SCHEMA_CHANNEL_NOT_FOUND");

  private final LongSupplier nanoTime;
  private final Map<String, EvolvedSchemas> evolvedByPipe = new ConcurrentHashMap<>();
  // System.nanoTime() before which the evolver is off; 0 when it's on.
  private volatile long notEnabledUntilNanos;
  // System.nanoTime() before which calls are paused after one ran out of retries; 0 when not.
  private volatile long pausedUntilNanos;
  // Calls in a row that ran out of retries; kept across channels, so a rebalance doesn't reset it.
  private final AtomicInteger consecutiveRetriesExhausted = new AtomicInteger();

  /** What {@link #evolveIfNeeded} did. */
  public enum Result {
    /**
     * No call was needed: the schema was already evolved, isn't a struct, or the evolver is off.
     */
    NOT_NEEDED,
    /** The pipe's table was evolved to the schema. */
    EVOLVED,
    /**
     * Snowflake answered that evolve-schema is off for the account; the evolver is off for {@link
     * #NOT_ENABLED_RETRY_INTERVAL}.
     */
    NOT_ENABLED,
    /**
     * The schema needs a call, but calls are paused after one ran out of retries; no call was made,
     * and the record should be redelivered.
     */
    PAUSED,
    /**
     * Snowflake answered that the pipe doesn't support evolve-schema; the record should be appended
     * as it is, and no more calls are made for the pipe until a channel on it opens again.
     */
    PIPE_NOT_SUPPORTED
  }

  public PipeSchemaEvolver() {
    this(System::nanoTime);
  }

  @VisibleForTesting
  public PipeSchemaEvolver(LongSupplier nanoTime) {
    this.nanoTime = nanoTime;
  }

  /**
   * Whether the connector evolves tables through the SDK: the evolve-schema feature is on, with
   * server-side validation and schematization, the only rows whose columns come from the record
   * schema.
   */
  public static boolean isEnabled(SinkTaskConfig config) {
    return config.isEvolveSchemaEnabled()
        && config.getValidation() == SnowflakeValidation.SERVER_SIDE
        && config.isEnableSchematization();
  }

  /**
   * Evolves {@code pipe}'s table to {@code columnSchema}, unless it was already evolved for {@code
   * valueSchema}. Does nothing if {@code valueSchema} is not a struct, while the evolver is off
   * because evolve-schema was found to be off for the account, or once Snowflake answered that
   * {@code pipe} doesn't support it. Makes no call, and returns {@link Result#PAUSED}, for a schema
   * that needs one while calls are paused after one ran out of retries.
   *
   * @param client the SDK client for {@code pipe}
   * @param pipe pipe the record is appended to
   * @param channelName channel the record is appended to, for logging
   * @param offset Kafka offset of the record, for logging
   * @param valueSchema the record's value schema, used to recognize schemas already evolved
   * @param columnSchema the schema to send: {@code valueSchema} with top-level field names as the
   *     column names the connector writes
   * @return what was done
   * @throws SFException if the call fails, other than because evolve-schema is off for the account
   *     or the pipe doesn't support it
   */
  public Result evolveIfNeeded(
      SnowflakeStreamingIngestClient client,
      String pipe,
      String channelName,
      long offset,
      Schema valueSchema,
      Schema columnSchema) {
    if (isOff() || valueSchema == null || valueSchema.type() != Schema.Type.STRUCT) {
      return Result.NOT_NEEDED;
    }
    EvolvedSchemas evolved = evolvedByPipe.computeIfAbsent(pipe, p -> new EvolvedSchemas());
    synchronized (evolved) {
      // Converters reuse Schema instances, so the identity check skips hashing on most records.
      if (isOff() || evolved.pipeNotSupported || valueSchema == evolved.last) {
        return Result.NOT_NEEDED;
      }
      SFException rejection = evolved.rejected.get(valueSchema);
      if (rejection != null) {
        // Snowflake already rejected this schema itself; asking again would get the same answer.
        throw rejection;
      }
      Result result = Result.NOT_NEEDED;
      if (!evolved.schemas.contains(valueSchema)) {
        if (isPaused()) {
          return Result.PAUSED;
        }
        EvolveSchemaResult evolveResult;
        try {
          evolveResult =
              client.evolveSchema(
                  SchemaType.KAFKA_CONNECT,
                  ConnectSchemaJson.toJson(columnSchema).toString(),
                  /* normalizeColumnNames= */ false,
                  channelName,
                  Long.toString(offset));
        } catch (SFException e) {
          if (HTTP_RETRIES_EXHAUSTED_ERROR.equals(e.getErrorCodeName())) {
            consecutiveRetriesExhausted.incrementAndGet();
            long until = nanoTime.getAsLong() + RETRIES_EXHAUSTED_PAUSE.toNanos();
            // 0 means not paused, so a deadline that lands on 0 moves 1ns later.
            pausedUntilNanos = until == 0 ? 1 : until;
            throw e;
          }
          // Snowflake answered, so it isn't an outage.
          consecutiveRetriesExhausted.set(0);
          if (isPipeNotSupported(e)) {
            evolved.pipeNotSupported = true;
            LOGGER.warn(
                "Pipe {} doesn't support evolve-schema; records are appended without it until a"
                    + " channel on the pipe opens again: {}",
                pipe,
                e.getMessage());
            return Result.PIPE_NOT_SUPPORTED;
          }
          if (isRejectionOfTheSchema(e)) {
            if (evolved.rejected.size() >= MAX_SCHEMAS_PER_PIPE) {
              evolved.rejected.clear();
            }
            evolved.rejected.put(valueSchema, e);
          }
          if (!EVOLVE_SCHEMA_NOT_ENABLED.equals(e.getErrorCodeName())) {
            throw e;
          }
          long until = nanoTime.getAsLong() + NOT_ENABLED_RETRY_INTERVAL.toNanos();
          // 0 means on, so a deadline that lands on 0 moves 1ns later.
          notEnabledUntilNanos = until == 0 ? 1 : until;
          LOGGER.warn(
              "Evolve-schema is off for the account ({}); columns are added by the backend's"
                  + " schema evolution instead. Retrying in {}",
              e.getMessage(),
              NOT_ENABLED_RETRY_INTERVAL);
          return Result.NOT_ENABLED;
        }
        consecutiveRetriesExhausted.set(0);
        LOGGER.info(
            "Evolved schema for pipe {} at channel {} offset {}: added={}, alreadyPresent={},"
                + " madeNullable={}",
            pipe,
            channelName,
            offset,
            evolveResult.getColumnsAdded(),
            evolveResult.getColumnsAlreadyPresent(),
            evolveResult.getColumnsMadeNullable());
        if (evolved.schemas.size() >= MAX_SCHEMAS_PER_PIPE) {
          evolved.schemas.clear();
        }
        evolved.schemas.add(valueSchema);
        result = Result.EVOLVED;
      }
      evolved.last = valueSchema;
      return result;
    }
  }

  /**
   * Forgets the schemas evolved for {@code pipe}, those Snowflake rejected, and whether the pipe
   * supports evolve-schema, so the next record of each schema evolves the table again. Called when
   * a channel opens or reopens: the table or pipe may have been dropped and recreated.
   */
  public void forgetPipe(String pipe) {
    evolvedByPipe.remove(pipe);
  }

  /**
   * Whether {@code e} is Snowflake rejecting the schema itself, so the same schema would be
   * rejected again. Rejections about the table or pipe (schema evolution off on the table, a
   * missing privilege, a pipe not found) aren't: a grant or recreation can fix those.
   */
  private static boolean isRejectionOfTheSchema(SFException e) {
    String code = e.getSnowflakeErrorCode();
    return SF_API_USER_ERROR.equals(e.getErrorCodeName())
        && code != null
        && (code.equals(ERR_EVOLVE_SCHEMA_INVALID_SCHEMA)
            || code.startsWith(ERR_CHANNEL_SCHEMA_EVOLUTION_PREFIX));
  }

  private static boolean isPipeNotSupported(SFException e) {
    return SF_API_USER_ERROR.equals(e.getErrorCodeName())
        && ERR_EVOLVE_SCHEMA_PIPE_NOT_SUPPORTED.equals(e.getSnowflakeErrorCode());
  }

  /** Whether {@code e} is Snowflake answering that it can't find the pipe, table, or channel. */
  public static boolean isNotFound(SFException e) {
    return SF_API_USER_ERROR.equals(e.getErrorCodeName())
        && NOT_FOUND_CODES.contains(e.getSnowflakeErrorCode());
  }

  /**
   * Calls in a row, across the task's channels, that ran out of retries; reset when Snowflake
   * answers a call.
   */
  public int consecutiveRetriesExhausted() {
    return consecutiveRetriesExhausted.get();
  }

  private boolean isPaused() {
    long until = pausedUntilNanos;
    if (until == 0) {
      return false;
    }
    if (nanoTime.getAsLong() - until < 0) {
      return true;
    }
    pausedUntilNanos = 0;
    return false;
  }

  private boolean isOff() {
    long until = notEnabledUntilNanos;
    if (until == 0) {
      return false;
    }
    if (nanoTime.getAsLong() - until < 0) {
      return true;
    }
    notEnabledUntilNanos = 0;
    return false;
  }

  private static final class EvolvedSchemas {
    private final Set<Schema> schemas = new HashSet<>();
    private final Map<Schema, SFException> rejected = new HashMap<>();
    private Schema last;
    // Snowflake answered that the pipe doesn't support evolve-schema.
    private boolean pipeNotSupported;
  }
}
