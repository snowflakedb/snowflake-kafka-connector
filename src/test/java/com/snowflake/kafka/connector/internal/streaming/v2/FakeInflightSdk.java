package com.snowflake.kafka.connector.internal.streaming.v2;

/**
 * Stand-ins for SDK channel types with and without the snowpipe-streaming {@code
 * getInflightUsage()} API. They are public because the connector resolves them through {@code
 * MethodHandles.publicLookup()}, like the SDK classes.
 */
public final class FakeInflightSdk {

  private FakeInflightSdk() {}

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
