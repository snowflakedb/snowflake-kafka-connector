package com.snowflake.kafka.connector;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.snowflake.kafka.connector.internal.telemetry.SnowflakeTelemetryService;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.HashMap;
import org.junit.jupiter.api.Test;
import org.objenesis.ObjenesisStd;

/**
 * Telemetry failures, including linkage errors from Kafka classes missing on the worker, must not
 * fail connector start or stop (GitHub #1610).
 */
public class SnowflakeStreamingSinkConnectorTelemetryTest {

  private static SnowflakeStreamingSinkConnector connectorWith(SnowflakeTelemetryService telemetry)
      throws Exception {
    SnowflakeStreamingSinkConnector connector =
        new ObjenesisStd().newInstance(SnowflakeStreamingSinkConnector.class);
    setField(connector, "telemetryClient", telemetry);
    setField(connector, "config", new HashMap<String, String>());
    return connector;
  }

  private static void setField(Object target, String fieldName, Object value) throws Exception {
    Field field = SnowflakeStreamingSinkConnector.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(target, value);
  }

  private static void reportStartTelemetry(SnowflakeStreamingSinkConnector connector)
      throws Exception {
    Method method = SnowflakeStreamingSinkConnector.class.getDeclaredMethod("reportStartTelemetry");
    method.setAccessible(true);
    method.invoke(connector);
  }

  @Test
  public void reportStartTelemetry_linkageError_doesNotThrow() throws Exception {
    SnowflakeTelemetryService telemetry = mock(SnowflakeTelemetryService.class);
    doThrow(new NoClassDefFoundError("org/apache/kafka/common/utils/AppInfoParser"))
        .when(telemetry)
        .reportKafkaConnectStart(anyLong(), anyMap());

    reportStartTelemetry(connectorWith(telemetry)); // must not throw

    verify(telemetry).reportKafkaConnectStart(anyLong(), anyMap());
  }

  @Test
  public void reportStartTelemetry_runtimeException_doesNotThrow() throws Exception {
    SnowflakeTelemetryService telemetry = mock(SnowflakeTelemetryService.class);
    doThrow(new RuntimeException("boom"))
        .when(telemetry)
        .reportKafkaConnectStart(anyLong(), anyMap());

    reportStartTelemetry(connectorWith(telemetry)); // must not throw
  }

  @Test
  public void stop_telemetryLinkageError_doesNotThrow() throws Exception {
    SnowflakeTelemetryService telemetry = mock(SnowflakeTelemetryService.class);
    doThrow(new NoClassDefFoundError("org/apache/kafka/common/utils/AppInfoParser"))
        .when(telemetry)
        .reportKafkaConnectStop(anyLong());

    connectorWith(telemetry).stop(); // must not throw

    verify(telemetry).reportKafkaConnectStop(anyLong());
  }
}
