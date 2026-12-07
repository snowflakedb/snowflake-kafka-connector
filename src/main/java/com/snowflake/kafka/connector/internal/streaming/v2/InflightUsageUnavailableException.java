package com.snowflake.kafka.connector.internal.streaming.v2;

/**
 * Unchecked exception signalling that a channel's inflight rows or bytes could not be read while
 * the channel and its client are open: the SDK failed to read the channel's counters or returned an
 * invalid value. The usage is unknown, not zero.
 */
public final class InflightUsageUnavailableException extends RuntimeException {

  public InflightUsageUnavailableException(String message, Throwable cause) {
    super(message, cause);
  }
}
