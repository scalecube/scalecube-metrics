package io.scalecube.metrics;

import org.agrona.DirectBuffer;

public interface HistogramMetric {

  DirectBuffer keyBuffer();

  /**
   * Records value. Negative value is recorded as 0, value above {@code highestTrackableValue} is
   * recorded as {@code highestTrackableValue}.
   *
   * @param value value
   */
  void record(long value);
}
