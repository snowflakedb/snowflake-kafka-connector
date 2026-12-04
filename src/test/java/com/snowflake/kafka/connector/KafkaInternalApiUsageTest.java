package com.snowflake.kafka.connector;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Guards against linking production code to Kafka internals that have been moved between releases.
 * The connector runs against the worker's Kafka jars, so a moved class fails it at runtime with
 * {@code NoClassDefFoundError} even though it compiles (GitHub #1610).
 *
 * <p>Scans the compiled production classes, so fully qualified references are caught as well as
 * imports.
 */
public class KafkaInternalApiUsageTest {

  private static final List<String> FORBIDDEN_REFERENCES =
      Arrays.asList(
          "org/apache/kafka/common/utils/internals/",
          "org/apache/kafka/common/utils/AppInfoParser",
          "org/apache/kafka/common/utils/SecurityUtils",
          "org/apache/kafka/common/utils/ConfigUtils",
          "org/apache/kafka/common/utils/LogContext");

  @Test
  public void productionClassesDoNotReferenceMovedKafkaInternals() throws Exception {
    Path mainClasses =
        Paths.get(
            SnowflakeStreamingSinkConnector.class
                .getProtectionDomain()
                .getCodeSource()
                .getLocation()
                .toURI());
    assertTrue(Files.isDirectory(mainClasses), "expected compiled classes at " + mainClasses);

    List<Path> classFiles;
    try (Stream<Path> files = Files.walk(mainClasses)) {
      classFiles = files.filter(p -> p.toString().endsWith(".class")).collect(Collectors.toList());
    }
    assertFalse(classFiles.isEmpty(), "no compiled classes found under " + mainClasses);

    List<String> offenders =
        classFiles.stream()
            .flatMap(KafkaInternalApiUsageTest::forbiddenReferences)
            .collect(Collectors.toList());

    assertTrue(offenders.isEmpty(), "Kafka internal classes referenced: " + offenders);
  }

  private static Stream<String> forbiddenReferences(Path classFile) {
    String contents;
    try {
      // Class references are stored as UTF-8 strings in the constant pool.
      contents = new String(Files.readAllBytes(classFile), StandardCharsets.ISO_8859_1);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return FORBIDDEN_REFERENCES.stream()
        .filter(contents::contains)
        .map(ref -> classFile.getFileName() + " -> " + ref);
  }
}
