package com.snowflake.kafka.connector.records;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.avro.NameValidator;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;

/**
 * Avro schema parsing that accepts the same schema texts as Avro 1.11, which Kafka Connector v3
 * used.
 *
 * <p>Avro 1.11 checks that record, enum, and fixed names, field names, enum symbols, and aliases
 * are valid identifiers, and does not check the namespace. Avro 1.12 also checks every namespace
 * part, so a schema registered with a namespace such as {@code com.my-company} fails to parse. The
 * parsers here skip name validation and then apply the Avro 1.11 checks.
 */
final class V3SnowpipeAvroSchemas {
  private V3SnowpipeAvroSchemas() {}

  /** Parses {@code json} the way Avro 1.11 does. */
  static Schema parse(String json) {
    Schema parsed = lenientParser().parse(json);
    requireValidNames(parsed);
    return parsed;
  }

  private static Schema.Parser lenientParser() {
    return new Schema.Parser(NameValidator.NO_VALIDATION);
  }

  private static void requireValidNames(Schema schema) {
    requireValidNames(schema, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  private static void requireValidNames(Schema schema, Set<Schema> visited) {
    if (!visited.add(schema)) {
      return;
    }
    switch (schema.getType()) {
      case RECORD:
        requireValidName(schema.getName());
        requireValidAliases(schema);
        for (Schema.Field field : schema.getFields()) {
          requireValidName(field.name());
          requireValidNames(field.schema(), visited);
        }
        break;
      case ENUM:
        requireValidName(schema.getName());
        requireValidAliases(schema);
        for (String symbol : schema.getEnumSymbols()) {
          requireValidName(symbol);
        }
        break;
      case FIXED:
        requireValidName(schema.getName());
        requireValidAliases(schema);
        break;
      case ARRAY:
        requireValidNames(schema.getElementType(), visited);
        break;
      case MAP:
        requireValidNames(schema.getValueType(), visited);
        break;
      case UNION:
        for (Schema branch : schema.getTypes()) {
          requireValidNames(branch, visited);
        }
        break;
      default:
        break;
    }
  }

  private static void requireValidAliases(Schema schema) {
    for (String alias : schema.getAliases()) {
      requireValidName(alias.substring(alias.lastIndexOf('.') + 1));
    }
  }

  private static void requireValidName(String name) {
    NameValidator.Result result = NameValidator.UTF_VALIDATOR.validate(name);
    if (!result.isOK()) {
      throw new SchemaParseException(result.getErrors());
    }
  }

  /** Schema Registry schema provider that parses Avro schemas with {@link #parse}. */
  static final class Provider extends AvroSchemaProvider {
    @Override
    public ParsedSchema parseSchemaOrElseThrow(
        io.confluent.kafka.schemaregistry.client.rest.entities.Schema schema,
        boolean isNew,
        boolean normalize) {
      return new LenientAvroSchema(
          schema.getSchema(),
          schema.getReferences(),
          resolveReferences(schema),
          schema.getMetadata(),
          schema.getRuleSet(),
          null,
          false);
    }
  }

  /** A Schema Registry Avro schema parsed with {@link #parse}'s rules. */
  static final class LenientAvroSchema extends AvroSchema {
    LenientAvroSchema(String schemaString) {
      this(schemaString, Collections.emptyList(), Collections.emptyMap(), null, null, null, false);
    }

    LenientAvroSchema(
        String schemaString,
        List<SchemaReference> references,
        Map<String, String> resolvedReferences,
        Metadata metadata,
        RuleSet ruleSet,
        Integer version,
        boolean isNew) {
      super(schemaString, references, resolvedReferences, metadata, ruleSet, version, isNew);
      if (rawSchema() != null) {
        requireValidNames(rawSchema());
      }
    }

    @Override
    protected Schema.Parser getParser() {
      return lenientParser().setValidateDefaults(isNew());
    }
  }
}
