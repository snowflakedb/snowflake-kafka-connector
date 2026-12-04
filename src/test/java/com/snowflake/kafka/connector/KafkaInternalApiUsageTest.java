package com.snowflake.kafka.connector;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

/**
 * Guards against linking production code to Kafka internals, which can move between releases. The
 * connector runs against the worker's Kafka jars, so a moved class fails it at runtime with {@code
 * NoClassDefFoundError} even though it compiles (GitHub #1610).
 */
public class KafkaInternalApiUsageTest {

  @Test
  public void productionClassesDoNotReferenceKafkaInternals() {
    JavaClasses productionClasses =
        new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_JARS)
            .importPackages("com.snowflake.kafka.connector");

    // common.utils is not Kafka public API. It is blocked as a whole, not just the classes that
    // have moved so far, because Kafka keeps moving its contents into internals (KAFKA-20297).
    noClasses()
        .should()
        .dependOnClassesThat()
        .resideInAPackage("org.apache.kafka.common.utils..")
        .because("Kafka internals move between releases and break the connector (GitHub #1610)")
        .check(productionClasses);
  }
}
