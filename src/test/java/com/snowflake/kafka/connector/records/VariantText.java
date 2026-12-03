package com.snowflake.kafka.connector.records;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

/**
 * The value Snowflake stores when it parses a JSON text into a VARIANT, for comparing two texts.
 *
 * <p>Snowflake sorts object keys and decodes string escapes, so key order and escaping don't
 * matter. A number's stored value and type depend on its exact text ({@code 1.0} is an INTEGER,
 * {@code 0.1} a DECIMAL, {@code 1.0E20} a DOUBLE), so numbers compare by their text. Numbers
 * written with an exponent are stored as a DOUBLE, so those compare by their double value.
 */
final class VariantText {
  private static final JsonFactory FACTORY =
      JsonFactory.builder()
          .streamReadConstraints(
              StreamReadConstraints.builder()
                  .maxNestingDepth(Integer.MAX_VALUE)
                  .maxNumberLength(Integer.MAX_VALUE)
                  .maxStringLength(Integer.MAX_VALUE)
                  .maxNameLength(Integer.MAX_VALUE)
                  .maxDocumentLength(-1)
                  .build())
          .build();

  private VariantText() {}

  /** Returns a value that equals another iff both texts parse to the same Snowflake VARIANT. */
  static Object of(String json) {
    try (JsonParser parser = FACTORY.createParser(json)) {
      Object value = read(parser, parser.nextToken());
      if (parser.nextToken() != null) {
        throw new IllegalArgumentException("Trailing content after JSON value: " + json);
      }
      return value;
    } catch (IOException e) {
      throw new IllegalArgumentException("Not valid JSON: " + json, e);
    }
  }

  private static Object read(JsonParser parser, JsonToken token) throws IOException {
    switch (token) {
      case START_OBJECT:
        {
          TreeMap<String, Object> object = new TreeMap<>();
          while (parser.nextToken() == JsonToken.FIELD_NAME) {
            String name = parser.currentName();
            if (object.put(name, read(parser, parser.nextToken())) != null) {
              throw new IllegalArgumentException("Duplicate key " + name);
            }
          }
          return object;
        }
      case START_ARRAY:
        {
          List<Object> array = new ArrayList<>();
          JsonToken next;
          while ((next = parser.nextToken()) != JsonToken.END_ARRAY) {
            array.add(read(parser, next));
          }
          return array;
        }
      case VALUE_STRING:
        return parser.getText();
      case VALUE_NUMBER_INT:
      case VALUE_NUMBER_FLOAT:
        return new NumberText(parser.getText());
      case VALUE_TRUE:
        return Boolean.TRUE;
      case VALUE_FALSE:
        return Boolean.FALSE;
      case VALUE_NULL:
        return null;
      default:
        throw new IllegalArgumentException("Unexpected JSON token " + token);
    }
  }

  // Before JDK 19, Double.toString and Float.toString don't print the shortest text that identifies
  // the value, so the same float or double prints with different digits than on a newer JDK.
  private static final boolean SHORTEST_FLOATING_POINT_TEXT = Runtime.version().feature() >= 19;

  private static final class NumberText {
    private final String text;
    private final boolean exponent;
    private final boolean fractional;

    NumberText(String text) {
      this.text = text;
      this.exponent = text.indexOf('e') >= 0 || text.indexOf('E') >= 0;
      this.fractional = exponent || text.indexOf('.') >= 0;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof NumberText)) {
        return false;
      }
      NumberText that = (NumberText) other;
      if (text.equals(that.text)) {
        return true;
      }
      if (exponent && that.exponent && sameDouble(that)) {
        return true;
      }
      return !SHORTEST_FLOATING_POINT_TEXT
          && fractional
          && that.fractional
          && Float.compare(Float.parseFloat(text), Float.parseFloat(that.text)) == 0;
    }

    private boolean sameDouble(NumberText that) {
      return Double.compare(Double.parseDouble(text), Double.parseDouble(that.text)) == 0;
    }

    @Override
    public int hashCode() {
      return fractional ? Float.hashCode(Float.parseFloat(text)) : text.hashCode();
    }

    @Override
    public String toString() {
      return text;
    }
  }
}
