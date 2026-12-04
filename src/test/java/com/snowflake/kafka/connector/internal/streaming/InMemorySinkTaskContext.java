package com.snowflake.kafka.connector.internal.streaming;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;

/* In memory implementation of SinkTaskContext used for testing */
public class InMemorySinkTaskContext implements SinkTaskContext {
  private final Map<TopicPartition, Long> offsets = new HashMap();
  private long timeoutMs = -1L;
  private Set<TopicPartition> assignment;
  private final Set<TopicPartition> paused = new HashSet<>();
  private final List<Set<TopicPartition>> pauseCalls = new ArrayList<>();
  private final List<Set<TopicPartition>> resumeCalls = new ArrayList<>();

  public InMemorySinkTaskContext(Set<TopicPartition> assignment) {
    this.assignment = assignment;
  }

  public Map<String, String> configs() {
    throw new UnsupportedOperationException();
  }

  public void offset(Map<TopicPartition, Long> offsets) {
    this.offsets.putAll(offsets);
  }

  public void offset(TopicPartition tp, long offset) {
    this.offsets.put(tp, offset);
  }

  /** Returns the last offset set for the given partition, or -1 if not set. */
  public long offset(TopicPartition tp) {
    return this.offsets.getOrDefault(tp, -1L);
  }

  public void timeout(long timeoutMs) {
    this.timeoutMs = timeoutMs;
  }

  /** The timeout last requested, or -1 if none is pending. Kafka Connect clears it on each poll. */
  public long timeout() {
    return this.timeoutMs;
  }

  public Set<TopicPartition> assignment() {
    return this.assignment;
  }

  /** Like Kafka Connect, rejects a partition that is not assigned to the task. */
  public void pause(TopicPartition... partitions) {
    requireAssigned("pause", partitions);
    pauseCalls.add(new HashSet<>(Arrays.asList(partitions)));
    paused.addAll(Arrays.asList(partitions));
  }

  /** Like Kafka Connect, rejects a partition that is not assigned to the task. */
  public void resume(TopicPartition... partitions) {
    requireAssigned("resume", partitions);
    resumeCalls.add(new HashSet<>(Arrays.asList(partitions)));
    paused.removeAll(Arrays.asList(partitions));
  }

  private void requireAssigned(String action, TopicPartition... partitions) {
    for (TopicPartition partition : partitions) {
      if (!assignment.contains(partition)) {
        throw new IllegalStateException(
            "Cannot " + action + " " + partition + ", which is not assigned: " + assignment);
      }
    }
  }

  /** Replaces the assignment, as a rebalance does. Partitions no longer assigned stay paused. */
  public void setAssignment(Set<TopicPartition> assignment) {
    this.assignment = assignment;
  }

  public Set<TopicPartition> pausedPartitions() {
    return paused;
  }

  /** The partitions of every pause call so far, in order. */
  public List<Set<TopicPartition>> pauseCalls() {
    return pauseCalls;
  }

  /** The partitions of every resume call so far, in order. */
  public List<Set<TopicPartition>> resumeCalls() {
    return resumeCalls;
  }

  /** Whether any offset was set, which Kafka Connect turns into a rewind. */
  public boolean hasOffsets() {
    return !offsets.isEmpty();
  }

  public void requestCommit() {}

  public ErrantRecordReporter errantRecordReporter() {
    return new ErrantRecordReporter() {
      @Override
      public Future<Void> report(SinkRecord record, Throwable error) {
        return Executors.newCachedThreadPool().submit(() -> null);
      }
    };
  }
}
