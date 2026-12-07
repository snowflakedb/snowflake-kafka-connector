package com.snowflake.kafka.connector.internal.streaming.v2;

import com.snowflake.ingest.streaming.SnowflakeStreamingIngestChannel;

/**
 * Stand-ins for SDK channel types with and without the snowpipe-streaming {@code
 * getInflightUsage()} API. They are public because the connector resolves them through {@code
 * MethodHandles.publicLookup()}, like the SDK classes.
 */
public final class FakeInflightSdk {

  private FakeInflightSdk() {}

  /**
   * Whether the snowpipe-streaming SDK on the test classpath provides {@code getInflightUsage()}.
   * Tests that need the SDK with or without it skip themselves on the other.
   */
  public static boolean sdkHasInflightUsage() {
    try {
      SnowflakeStreamingIngestChannel.class.getMethod(ChannelInflightMetrics.SDK_USAGE_METHOD);
      return true;
    } catch (NoSuchMethodException e) {
      return false;
    }
  }

  /** A channel type without inflight usage. */
  public interface WithoutUsage {}

  /** A fake SDK {@code InflightUsage}. */
  public static final class Usage {
    private final long rows;
    private final long bytes;

    public Usage(long rows, long bytes) {
      this.rows = rows;
      this.bytes = bytes;
    }

    public long getRows() {
      return rows;
    }

    public long getBytes() {
      return bytes;
    }
  }

  /** A channel type that provides inflight usage. */
  public interface WithUsage {
    Usage getInflightUsage();
  }

  /** A channel type whose inflight usage has no row count. */
  public interface WithUsageWithoutRows {
    WithoutRows getInflightUsage();
  }

  /** A usage type without {@code getRows()}. */
  public static final class WithoutRows {
    public long getBytes() {
      return 0;
    }
  }
}
