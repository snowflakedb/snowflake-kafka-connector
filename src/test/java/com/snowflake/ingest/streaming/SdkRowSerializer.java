package com.snowflake.ingest.streaming;

import com.snowflake.shaded.jackson.databind.ObjectWriter;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/** Serializes column values with the Snowpipe Streaming SDK's own NDJSON row writer. */
public final class SdkRowSerializer {
  private static final String COLUMN = "c";
  private static final ObjectWriter WRITER = Utils.getNdJsonObjectWriter(BinaryInputFormat.BASE64);

  private SdkRowSerializer() {}

  /** Returns the JSON text the SDK sends for {@code value} as the value of a column. */
  public static String serializeColumnValue(Object value) {
    Map<String, Object> row = new HashMap<>();
    row.put(COLUMN, value);
    String text =
        new String(
            Utils.serializeRowsToBytes(Collections.singletonList(row), WRITER),
            StandardCharsets.UTF_8);
    String prefix = "{\"" + COLUMN + "\":";
    if (!text.startsWith(prefix) || !text.endsWith("}")) {
      throw new IllegalStateException("Unexpected SDK row text: " + text);
    }
    return text.substring(prefix.length(), text.length() - 1);
  }
}
