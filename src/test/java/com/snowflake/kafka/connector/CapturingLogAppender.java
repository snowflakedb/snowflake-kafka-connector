package com.snowflake.kafka.connector;

import java.util.ArrayList;
import java.util.List;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.spi.LoggingEvent;

/** Log4j appender that records the rendered message of every event it receives. */
public class CapturingLogAppender extends AppenderSkeleton {
  private final List<String> messages = new ArrayList<>();

  @Override
  protected void append(LoggingEvent event) {
    messages.add(event.getRenderedMessage());
  }

  @Override
  public void close() {}

  @Override
  public boolean requiresLayout() {
    return false;
  }

  /** Returns the captured messages in the order they were logged. */
  public List<String> messages() {
    return messages;
  }

  /** Returns all captured messages joined with a line break after each. */
  public String rendered() {
    StringBuilder out = new StringBuilder();
    messages.forEach(message -> out.append(message).append('\n'));
    return out.toString();
  }
}
