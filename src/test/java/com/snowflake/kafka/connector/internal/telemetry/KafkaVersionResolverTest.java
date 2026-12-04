package com.snowflake.kafka.connector.internal.telemetry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class KafkaVersionResolverTest {

  @TempDir Path tempDir;

  @Test
  public void getKafkaVersion_readsVersionFromKafkaClients() {
    String version = KafkaVersionResolver.getKafkaVersion();

    assertNotEquals(KafkaVersionResolver.UNKNOWN, version);
    assertTrue(version.matches("\\d+\\.\\d+.*"), "unexpected Kafka version: " + version);
  }

  @Test
  public void resolve_resourceMissing_returnsUnknown() throws Exception {
    // A null parent delegates only to the bootstrap loader, which has no kafka-clients.
    try (URLClassLoader emptyLoader = new URLClassLoader(new URL[0], null)) {
      assertEquals(KafkaVersionResolver.UNKNOWN, KafkaVersionResolver.resolve(emptyLoader));
    }
  }

  @Test
  public void resolve_versionPropertyMissing_returnsUnknown() throws Exception {
    try (URLClassLoader loader = loaderWithVersionFile("commitId=abc\n")) {
      assertEquals(KafkaVersionResolver.UNKNOWN, KafkaVersionResolver.resolve(loader));
    }
  }

  @Test
  public void resolve_trimsVersion() throws Exception {
    try (URLClassLoader loader = loaderWithVersionFile("version= 4.4.0 \n")) {
      assertEquals("4.4.0", KafkaVersionResolver.resolve(loader));
    }
  }

  private URLClassLoader loaderWithVersionFile(String contents) throws Exception {
    Path file = tempDir.resolve(KafkaVersionResolver.VERSION_RESOURCE);
    Files.createDirectories(file.getParent());
    Files.write(file, contents.getBytes(StandardCharsets.UTF_8));
    return new URLClassLoader(new URL[] {tempDir.toUri().toURL()}, null);
  }
}
