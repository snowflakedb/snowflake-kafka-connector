package com.snowflake.kafka.connector.internal.streaming.v2;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.snowflake.ingest.streaming.SFException;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestChannel;
import com.snowflake.kafka.connector.internal.streaming.channel.InflightUsage;
import java.lang.reflect.Method;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

class ChannelInflightMetricsTest {

  private static final String ROWS_KEY = "snowflake.streaming.max.task.inflight.rows";
  private static final String MEGABYTES_KEY = "snowflake.streaming.max.task.inflight.megabytes";

  private static final String NO_SDK_USAGE = "the SDK on the classpath lacks getInflightUsage";
  private static final String SDK_USAGE = "the SDK on the classpath provides getInflightUsage";

  /**
   * An SDK channel that also provides {@link FakeInflightSdk.WithUsage}. Only usable with an SDK
   * without its own {@code getInflightUsage()}, whose return type would clash with the fake one.
   */
  private static SnowflakeStreamingIngestChannel channelWithUsage() {
    assumeFalse(FakeInflightSdk.sdkHasInflightUsage(), SDK_USAGE);
    return mock(
        SnowflakeStreamingIngestChannel.class,
        withSettings().extraInterfaces(FakeInflightSdk.WithUsage.class));
  }

  // --- reading through the SDK inflight usage API ---

  @Test
  void readerReadsRowsAndBytesFromOneUsageCall() throws Exception {
    SnowflakeStreamingIngestChannel channel = channelWithUsage();
    FakeInflightSdk.WithUsage usage = (FakeInflightSdk.WithUsage) channel;
    when(usage.getInflightUsage())
        .thenReturn(new FakeInflightSdk.Usage(7, 700), new FakeInflightSdk.Usage(8, 800));
    ChannelInflightMetrics.InflightReader reader =
        ChannelInflightMetrics.readerOf(FakeInflightSdk.WithUsage.class);

    assertEquals(new InflightUsage(7, 700), reader.read(channel));
    assertEquals(new InflightUsage(8, 800), reader.read(channel));
    verify(usage, times(2)).getInflightUsage();
  }

  @Test
  void readerPassesTheSdkExceptionThroughUnwrapped() throws Exception {
    SnowflakeStreamingIngestChannel channel = channelWithUsage();
    SFException failure = new SFException("ClosedChannelError", "closed", 409, "Conflict");
    when(((FakeInflightSdk.WithUsage) channel).getInflightUsage()).thenThrow(failure);

    ChannelInflightMetrics.InflightReader reader =
        ChannelInflightMetrics.readerOf(FakeInflightSdk.WithUsage.class);

    assertSame(failure, assertThrows(SFException.class, () -> reader.read(channel)));
  }

  @Test
  void sdkReaderReadsRowsAndBytesFromTheSdkChannel() throws Exception {
    assumeTrue(FakeInflightSdk.sdkHasInflightUsage(), NO_SDK_USAGE);
    SnowflakeStreamingIngestChannel channel = mock(SnowflakeStreamingIngestChannel.class);
    // Reflection, because the connector compiles against an SDK that may lack the method.
    Method getUsage =
        SnowflakeStreamingIngestChannel.class.getMethod(ChannelInflightMetrics.SDK_USAGE_METHOD);
    Object usage =
        getUsage.getReturnType().getConstructor(long.class, long.class).newInstance(7L, 700L);
    when(getUsage.invoke(channel)).thenReturn(usage);

    assertEquals(new InflightUsage(7, 700), ChannelInflightMetrics.SDK_READER.read(channel));
  }

  @Test
  void sdkReaderPassesTheSdkExceptionThroughUnwrapped() throws Exception {
    assumeTrue(FakeInflightSdk.sdkHasInflightUsage(), NO_SDK_USAGE);
    SnowflakeStreamingIngestChannel channel = mock(SnowflakeStreamingIngestChannel.class);
    Method getUsage =
        SnowflakeStreamingIngestChannel.class.getMethod(ChannelInflightMetrics.SDK_USAGE_METHOD);
    SFException failure = new SFException("ClosedChannelError", "closed", 409, "Conflict");
    when(getUsage.invoke(channel)).thenThrow(failure);

    assertSame(
        failure,
        assertThrows(SFException.class, () -> ChannelInflightMetrics.SDK_READER.read(channel)));
  }

  @Test
  void sdkReaderReportsNoUsageApiWhenTheSdkOnTheClasspathHasNone() {
    assumeFalse(FakeInflightSdk.sdkHasInflightUsage(), SDK_USAGE);
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                ChannelInflightMetrics.SDK_READER.read(
                    mock(SnowflakeStreamingIngestChannel.class)));
    assertTrue(thrown.getMessage().contains("getInflightUsage"), thrown.getMessage());
  }

  // --- requireSdkSupport ---

  @Test
  void sdkSupportNotRequiredWhenBothCapsDisabled() {
    assertDoesNotThrow(
        () ->
            ChannelInflightMetrics.requireSdkSupport(0, 0, SnowflakeStreamingIngestChannel.class));
  }

  @Test
  void sdkSupportPassesWhenSdkChannelProvidesInflightUsage() {
    assertDoesNotThrow(
        () -> ChannelInflightMetrics.requireSdkSupport(1, 1, FakeInflightSdk.WithUsage.class));
  }

  @Test
  void sdkSupportFailsWhenSdkChannelLacksInflightUsage() {
    ConnectException thrown =
        assertThrows(
            ConnectException.class,
            () ->
                ChannelInflightMetrics.requireSdkSupport(1, 0, FakeInflightSdk.WithoutUsage.class));
    assertTrue(thrown.getMessage().contains(ROWS_KEY), thrown.getMessage());
    assertTrue(thrown.getMessage().contains(MEGABYTES_KEY), thrown.getMessage());
    assertTrue(thrown.getMessage().contains("getInflightUsage"), thrown.getMessage());
    assertInstanceOf(NoSuchMethodException.class, thrown.getCause());
  }

  @Test
  void sdkSupportFollowsTheSdkOnTheClasspath() {
    if (FakeInflightSdk.sdkHasInflightUsage()) {
      assertDoesNotThrow(() -> ChannelInflightMetrics.requireSdkSupport(1, 0));
    } else {
      assertThrows(ConnectException.class, () -> ChannelInflightMetrics.requireSdkSupport(1, 0));
    }
  }

  @Test
  void sdkSupportFailsWhenSdkInflightUsageLacksRows() {
    ConnectException thrown =
        assertThrows(
            ConnectException.class,
            () ->
                ChannelInflightMetrics.requireSdkSupport(
                    0, 1, FakeInflightSdk.WithUsageWithoutRows.class));
    assertTrue(thrown.getMessage().contains(ROWS_KEY), thrown.getMessage());
    assertTrue(thrown.getMessage().contains(MEGABYTES_KEY), thrown.getMessage());
    assertInstanceOf(NoSuchMethodException.class, thrown.getCause());
  }
}
