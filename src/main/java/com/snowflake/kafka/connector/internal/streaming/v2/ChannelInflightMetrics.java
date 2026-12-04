package com.snowflake.kafka.connector.internal.streaming.v2;

import com.google.common.annotations.VisibleForTesting;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestChannel;
import com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams;
import com.snowflake.kafka.connector.internal.streaming.channel.InflightUsage;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import org.apache.kafka.connect.errors.ConnectException;

/**
 * Reads the per-channel inflight rows and bytes that snowpipe-streaming tracks: what a channel
 * instance has accepted and Snowflake has not yet acknowledged.
 *
 * <p>Each read returns the SDK's live counters, the same ones it uses to enforce its own
 * per-channel inflight limits. A read includes everything this task has appended to the channel
 * instance, so a limit checked against these values after appending a batch can be exceeded by at
 * most that batch.
 */
public final class ChannelInflightMetrics {

  /** Method of the SDK channel that returns its inflight usage. */
  static final String SDK_USAGE_METHOD = "getInflightUsage";

  /** Reads the inflight rows and bytes of an SDK channel instance in one call. */
  @FunctionalInterface
  public interface InflightReader {
    /**
     * @throws RuntimeException if the SDK cannot read the channel, for example because it closed
     */
    InflightUsage read(SnowflakeStreamingIngestChannel channel);
  }

  /** Reader of the snowpipe-streaming SDK on the classpath. */
  public static final InflightReader SDK_READER = SdkUsageHandles::read;

  private ChannelInflightMetrics() {}

  /**
   * Reader of the inflight usage API of {@code channelType}, through method handles resolved from
   * it the same way {@link #SDK_READER} resolves them from the SDK channel.
   */
  @VisibleForTesting
  static InflightReader readerOf(Class<?> channelType) throws ReflectiveOperationException {
    MethodHandle[] handles = SdkUsageHandles.resolve(channelType);
    return channel -> {
      try {
        Object usage = (Object) handles[0].invokeExact(channel);
        return new InflightUsage(
            (long) handles[1].invokeExact(usage), (long) handles[2].invokeExact(usage));
      } catch (RuntimeException | Error e) {
        throw e;
      } catch (Throwable e) {
        throw new IllegalStateException("Failed to read inflight usage", e);
      }
    };
  }

  /**
   * Fails when either task inflight cap is enabled and the snowpipe-streaming SDK on the classpath
   * does not provide {@code getInflightUsage()} on its channels.
   *
   * @throws ConnectException naming both cap config keys
   */
  public static void requireSdkSupport(long maxRows, long maxBytes) {
    requireSdkSupport(maxRows, maxBytes, SnowflakeStreamingIngestChannel.class);
  }

  static void requireSdkSupport(long maxRows, long maxBytes, Class<?> channelType) {
    if (maxRows <= 0 && maxBytes <= 0) {
      return;
    }
    try {
      SdkUsageHandles.resolve(channelType);
    } catch (ReflectiveOperationException e) {
      throw new ConnectException(
          String.format(
              "%s and %s require a snowpipe-streaming SDK whose %s provides %s() with getRows()"
                  + " and getBytes(), but it does not. Set both to 0 or run a connector version"
                  + " bundling such an SDK.",
              KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_MAX_TASK_INFLIGHT_ROWS,
              KafkaConnectorConfigParams.SNOWFLAKE_STREAMING_MAX_TASK_INFLIGHT_MEGABYTES,
              channelType.getName(),
              SDK_USAGE_METHOD),
          e);
    }
  }

  /**
   * Method handles of the SDK inflight usage API, resolved once when first used. They are static
   * finals so the JIT can inline the calls. With an SDK that lacks the API they stay null, and
   * {@link #requireSdkSupport} fails before any read when a cap is enabled.
   */
  private static final class SdkUsageHandles {
    private static final MethodHandle USAGE;
    private static final MethodHandle ROWS;
    private static final MethodHandle BYTES;

    static {
      MethodHandle[] handles = null;
      try {
        handles = resolve(SnowflakeStreamingIngestChannel.class);
      } catch (ReflectiveOperationException | LinkageError e) {
        // Reported by requireSdkSupport, which runs before any read when a cap is enabled.
      }
      USAGE = handles == null ? null : handles[0];
      ROWS = handles == null ? null : handles[1];
      BYTES = handles == null ? null : handles[2];
    }

    /**
     * Resolves {@code getInflightUsage()} of {@code channelType}, taking a {@link
     * SnowflakeStreamingIngestChannel}, and {@code getRows()} and {@code getBytes()} of the usage
     * it returns, typed on {@link Object}.
     */
    static MethodHandle[] resolve(Class<?> channelType) throws ReflectiveOperationException {
      Class<?> usageClass = channelType.getMethod(SDK_USAGE_METHOD).getReturnType();
      MethodHandles.Lookup lookup = MethodHandles.publicLookup();
      return new MethodHandle[] {
        lookup
            .findVirtual(channelType, SDK_USAGE_METHOD, MethodType.methodType(usageClass))
            .asType(MethodType.methodType(Object.class, SnowflakeStreamingIngestChannel.class)),
        lookup
            .findVirtual(usageClass, "getRows", MethodType.methodType(long.class))
            .asType(MethodType.methodType(long.class, Object.class)),
        lookup
            .findVirtual(usageClass, "getBytes", MethodType.methodType(long.class))
            .asType(MethodType.methodType(long.class, Object.class))
      };
    }

    static InflightUsage read(SnowflakeStreamingIngestChannel channel) {
      if (USAGE == null) {
        throw new IllegalStateException(
            "the snowpipe-streaming SDK on the classpath provides no " + SDK_USAGE_METHOD + "()");
      }
      try {
        Object usage = (Object) USAGE.invokeExact(channel);
        return new InflightUsage((long) ROWS.invokeExact(usage), (long) BYTES.invokeExact(usage));
      } catch (RuntimeException | Error e) {
        throw e;
      } catch (Throwable e) {
        throw new IllegalStateException("Failed to read inflight usage", e);
      }
    }
  }
}
