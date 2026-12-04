package com.snowflake.kafka.connector;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.snowflake.kafka.connector.internal.telemetry.SnowflakeTelemetryService;
import java.util.HashMap;
import org.junit.jupiter.api.Test;

/**
 * Telemetry failures, including linkage errors from Kafka classes missing on the worker, must not
 * fail connector start or stop (GitHub #1610).
 */
public class SnowflakeStreamingSinkConnectorTelemetryTest {

  @Test
  public void reportStartTelemetry_linkageError_doesNotThrow() {
    SnowflakeTelemetryService telemetry = mock(SnowflakeTelemetryService.class);
    doThrow(new NoClassDefFoundError("org/apache/kafka/common/utils/AppInfoParser"))
        .when(telemetry)
        .reportKafkaConnectStart(anyLong(), anyMap());

    SnowflakeStreamingSinkConnector.reportStartTelemetry(
        telemetry, 0L, new HashMap<>()); // must not throw

    verify(telemetry).reportKafkaConnectStart(anyLong(), anyMap());
  }

  @Test
  public void reportStartTelemetry_runtimeException_doesNotThrow() {
    SnowflakeTelemetryService telemetry = mock(SnowflakeTelemetryService.class);
    doThrow(new RuntimeException("boom"))
        .when(telemetry)
        .reportKafkaConnectStart(anyLong(), anyMap());

    SnowflakeStreamingSinkConnector.reportStartTelemetry(
        telemetry, 0L, new HashMap<>()); // must not throw
  }

  @Test
  public void reportStopTelemetry_linkageError_doesNotThrow() {
    SnowflakeTelemetryService telemetry = mock(SnowflakeTelemetryService.class);
    doThrow(new NoClassDefFoundError("org/apache/kafka/common/utils/AppInfoParser"))
        .when(telemetry)
        .reportKafkaConnectStop(anyLong());

    SnowflakeStreamingSinkConnector.reportStopTelemetry(telemetry, 0L); // must not throw

    verify(telemetry).reportKafkaConnectStop(anyLong());
  }
}
