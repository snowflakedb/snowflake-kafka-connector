package com.snowflake.kafka.connector.internal.telemetry;

import com.snowflake.kafka.connector.internal.KCLogger;
import java.io.InputStream;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;

/**
 * Resolves the Kafka version of the Connect worker the connector is running on.
 *
 * <p>Reads {@code kafka/kafka-version.properties}, the same resource Kafka's internal {@code
 * AppInfoParser} reads, instead of calling {@code AppInfoParser} directly. That class is not public
 * API and moved to {@code org.apache.kafka.common.utils.internals} in Kafka 4.4 (KAFKA-20297), so
 * linking against it fails the connector with {@code NoClassDefFoundError} on 4.4+ workers.
 *
 * <p>The resource is looked up through the classloader of {@link KafkaProducer}. Kafka Connect
 * always loads {@code org.apache.kafka.clients} from the worker, never from the plugin, so this
 * returns the worker's version even when the plugin bundles its own copy of kafka-clients.
 */
public final class KafkaVersionResolver {

  static final String UNKNOWN = "unknown";
  static final String VERSION_RESOURCE = "kafka/kafka-version.properties";

  private static final KCLogger LOGGER = new KCLogger(KafkaVersionResolver.class.getName());

  private static volatile String cachedVersion;

  private KafkaVersionResolver() {}

  /**
   * @return the worker's Kafka version, or {@code "unknown"} if it cannot be determined
   */
  public static String getKafkaVersion() {
    String version = cachedVersion;
    if (version == null) {
      version = resolve(KafkaProducer.class.getClassLoader());
      cachedVersion = version;
    }
    return version;
  }

  static String resolve(ClassLoader classLoader) {
    try (InputStream in = classLoader.getResourceAsStream(VERSION_RESOURCE)) {
      if (in == null) {
        LOGGER.warn("Could not determine Kafka version: {} not found", VERSION_RESOURCE);
        return UNKNOWN;
      }
      Properties props = new Properties();
      props.load(in);
      String version = props.getProperty("version");
      return version == null || version.trim().isEmpty() ? UNKNOWN : version.trim();
    } catch (Exception e) {
      LOGGER.warn("Could not determine Kafka version: {}", e.getMessage());
      return UNKNOWN;
    }
  }
}
