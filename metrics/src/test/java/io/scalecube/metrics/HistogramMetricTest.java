package io.scalecube.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.scalecube.metrics.MetricsReaderAgent.State;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.HdrHistogram.Histogram;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.CachedEpochClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class HistogramMetricTest {

  private static final long HIGHEST_TRACKABLE_VALUE = TimeUnit.SECONDS.toNanos(1);
  private static final double CONVERSION_FACTOR = 1e-3;
  private static final long RESOLUTION = TimeUnit.SECONDS.toMillis(1);
  private static final long RETRY_INTERVAL = TimeUnit.SECONDS.toMillis(1);

  private final CachedEpochClock epochClock = new CachedEpochClock();
  private final MetricsHandlerImpl metricsHandler = new MetricsHandlerImpl();
  private MetricsRecorder metricsRecorder;
  private MetricsReaderAgent metricsReaderAgent;

  @BeforeEach
  void beforeEach() {
    metricsRecorder =
        MetricsRecorder.launch(
            new MetricsRecorder.Context()
                .useAgentInvoker(true)
                .epochClock(epochClock)
                .dirDeleteOnShutdown(true));
    metricsReaderAgent =
        new MetricsReaderAgent(
            "reader",
            metricsRecorder.context().metricsDir(),
            true,
            epochClock,
            Duration.ofMillis(RETRY_INTERVAL),
            metricsHandler);

    // kick-off
    metricsRecorder.agentInvoker().invoke();

    // kick-off
    metricsReaderAgent.onStart();
    metricsReaderAgent.doWork();
  }

  @AfterEach
  void afterEach() {
    CloseHelper.quietCloseAll(metricsRecorder);
    if (metricsReaderAgent != null) {
      metricsReaderAgent.onClose();
    }
  }

  @Nested
  class Single {

    @Test
    void testRecord() {
      final var name = "foo";
      final var histogram =
          metricsRecorder.newHistogram(
              keyFlyweight ->
                  keyFlyweight
                      .tagsCount(3)
                      .stringValue("name", name)
                      .stringValue("kind", "k")
                      .stringValue("type", "t"),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board

      histogram.record(100);
      histogram.record(200);
      histogram.record(300);
      histogram.record(200);

      advanceClock(RESOLUTION);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();

      metricsHandler.assertHasRead();
      metricsHandler.assertName(name);
      assertEquals(4, metricsHandler.accumulated.getTotalCount(), "accumulated.totalCount");
      assertEquals(4, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
      metricsHandler.assertKey(
          key -> {
            Assertions.assertEquals(name, key.stringValue("name"), "name");
            Assertions.assertEquals("k", key.stringValue("kind"), "kind");
            Assertions.assertEquals("t", key.stringValue("type"), "type");
          });
    }

    @Test
    void testSmallConversionFactor() {
      final var histogram =
          metricsRecorder.newHistogram(
              keyFlyweight -> keyFlyweight.tagsCount(1).stringValue("name", "foo"),
              HIGHEST_TRACKABLE_VALUE,
              1e-6,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board

      histogram.record(100);

      advanceClock(RESOLUTION);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();

      metricsHandler.assertHasRead();
      assertEquals(1e-6, metricsHandler.conversionFactor, "conversionFactor");
    }

    @Test
    void testNegativeValueIsRecordedAsZero() {
      final var histogram =
          metricsRecorder.newHistogram(
              keyFlyweight -> keyFlyweight.tagsCount(1).stringValue("name", "foo"),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board

      histogram.record(-1);
      histogram.record(Long.MIN_VALUE);

      advanceClock(RESOLUTION);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();

      metricsHandler.assertHasRead();
      assertEquals(2, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
      assertEquals(0, metricsHandler.distinct.getMaxValue(), "distinct.maxValue");
    }

    @Test
    void testRepeatedSemantic() {
      final var name = "foo";
      final var histogram =
          metricsRecorder.newHistogram(
              keyFlyweight -> keyFlyweight.tagsCount(1).stringValue("name", name),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board

      for (int i = 1; i <= 4; i++) {
        histogram.record(100);
        histogram.record(200);
        histogram.record(300);
        histogram.record(200);

        advanceClock(RESOLUTION);
        metricsRecorder.agentInvoker().invoke();
        metricsReaderAgent.doWork();

        metricsHandler.assertHasRead();
        metricsHandler.assertName(name);
        assertEquals(i * 4, metricsHandler.accumulated.getTotalCount(), "accumulated.totalCount");
        assertEquals(4, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
      }
    }
  }

  @Nested
  class Aggregation {

    @Test
    void testRecord() {
      final var name = "foo";
      final var foo1 =
          metricsRecorder.newHistogram(
              keyFlyweight -> keyFlyweight.tagsCount(1).stringValue("name", name),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      final var foo2 =
          metricsRecorder.newHistogram(
              keyFlyweight -> keyFlyweight.tagsCount(1).stringValue("name", name),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board
      metricsRecorder.agentInvoker().invoke(); // on-board

      // foo1

      foo1.record(100);
      foo1.record(200);
      foo1.record(300);
      foo1.record(200);

      // foo2

      foo2.record(100);
      foo2.record(200);
      foo2.record(300);
      foo2.record(200);

      // publish

      advanceClock(RESOLUTION);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();

      metricsHandler.assertHasRead();
      metricsHandler.assertName(name);
      assertEquals(8, metricsHandler.accumulated.getTotalCount(), "accumulated.totalCount");
      assertEquals(8, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
    }

    @Test
    void testRecordWithTags() {
      final var name = "foo";
      final var foo1 =
          metricsRecorder.newHistogram(
              keyFlyweight ->
                  keyFlyweight
                      .tagsCount(3)
                      .stringValue("name", name)
                      .stringValue("kind", "k")
                      .stringValue("type", "t"),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      final var foo2 =
          metricsRecorder.newHistogram(
              keyFlyweight ->
                  keyFlyweight
                      .tagsCount(3)
                      .stringValue("name", name)
                      .stringValue("kind", "k")
                      .stringValue("type", "t"),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board
      metricsRecorder.agentInvoker().invoke(); // on-board

      // foo1

      foo1.record(100);
      foo1.record(200);
      foo1.record(300);
      foo1.record(200);

      // foo2

      foo2.record(100);
      foo2.record(200);
      foo2.record(300);
      foo2.record(200);

      // publish

      advanceClock(RESOLUTION);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();

      metricsHandler.assertHasRead();
      metricsHandler.assertName(name);
      assertEquals(8, metricsHandler.accumulated.getTotalCount(), "accumulated.totalCount");
      assertEquals(8, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
      metricsHandler.assertKey(
          key -> {
            Assertions.assertEquals(name, key.stringValue("name"), "name");
            Assertions.assertEquals("k", key.stringValue("kind"), "kind");
            Assertions.assertEquals("t", key.stringValue("type"), "type");
          });
    }

    @Test
    void testRepeatedSemantic() {
      final var name = "foo";
      final var foo1 =
          metricsRecorder.newHistogram(
              keyFlyweight -> keyFlyweight.tagsCount(1).stringValue("name", name),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      final var foo2 =
          metricsRecorder.newHistogram(
              keyFlyweight -> keyFlyweight.tagsCount(1).stringValue("name", name),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board
      metricsRecorder.agentInvoker().invoke(); // on-board

      for (int i = 1; i <= 4; i++) {
        // foo1

        foo1.record(100);
        foo1.record(200);
        foo1.record(300);
        foo1.record(200);

        // foo2

        foo2.record(100);
        foo2.record(200);
        foo2.record(300);
        foo2.record(200);

        // publish

        advanceClock(RESOLUTION);
        metricsRecorder.agentInvoker().invoke();
        metricsReaderAgent.doWork();

        metricsHandler.assertHasRead();
        metricsHandler.assertName(name);
        assertEquals(i * 8, metricsHandler.accumulated.getTotalCount(), "accumulated.totalCount");
        assertEquals(8, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
      }
    }
  }

  @Nested
  class Reconnection {

    @Test
    void testSilentWriterThenResume() {
      final var name = "foo";
      final var histogram =
          metricsRecorder.newHistogram(
              keyFlyweight ->
                  keyFlyweight
                      .tagsCount(3)
                      .stringValue("name", name)
                      .stringValue("kind", "k")
                      .stringValue("type", "t"),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board

      histogram.record(100);
      histogram.record(200);
      histogram.record(300);
      histogram.record(200);

      advanceClock(RESOLUTION);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();

      metricsHandler.assertHasRead();
      metricsHandler.assertName(name);
      assertEquals(4, metricsHandler.accumulated.getTotalCount(), "accumulated.totalCount");
      assertEquals(4, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
      metricsHandler.assertKey(
          key -> {
            Assertions.assertEquals(name, key.stringValue("name"), "name");
            Assertions.assertEquals("k", key.stringValue("kind"), "kind");
            Assertions.assertEquals("t", key.stringValue("type"), "type");
          });

      for (int i = 0; i < 5; i++) {
        // Reset
        metricsHandler.reset();

        // Advance
        advanceClock(RESOLUTION);
        metricsRecorder.agentInvoker().invoke();
        metricsReaderAgent.doWork();

        metricsHandler.assertKey(
            key -> {
              Assertions.assertEquals(name, key.stringValue("name"), "name");
              Assertions.assertEquals("k", key.stringValue("kind"), "kind");
              Assertions.assertEquals("t", key.stringValue("type"), "type");
            });

        // Verify that received empty histograms
        assertEquals(4, metricsHandler.accumulated.getTotalCount(), "accumulated.totalCount");
        assertEquals(0, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
      }

      // Silent writer (nothing transmitted) is not a reason to reconnect
      metricsHandler.reset();
      advanceClock(RESOLUTION * 10);
      metricsReaderAgent.doWork();
      assertEquals(State.READ_METRICS, metricsReaderAgent.state(), "metricsReaderAgent.state");

      // And once writer transmits again, it's read
      metricsRecorder.agentInvoker().invoke();
      advanceClock(RESOLUTION);
      metricsReaderAgent.doWork();
      metricsHandler.assertHasRead();
    }

    @Test
    void testMetricsClosedThenReconnect() {
      final var name = "foo";
      HistogramMetric histogram =
          metricsRecorder.newHistogram(
              keyFlyweight ->
                  keyFlyweight
                      .tagsCount(3)
                      .stringValue("name", name)
                      .stringValue("kind", "k")
                      .stringValue("type", "t"),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);
      metricsRecorder.agentInvoker().invoke(); // on-board

      histogram.record(100);
      histogram.record(200);
      histogram.record(300);
      histogram.record(200);

      advanceClock(RESOLUTION);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();

      metricsHandler.assertHasRead();
      metricsHandler.assertName(name);
      assertEquals(4, metricsHandler.accumulated.getTotalCount(), "accumulated.totalCount");
      assertEquals(4, metricsHandler.distinct.getTotalCount(), "distinct.totalCount");
      metricsHandler.assertKey(
          key -> {
            Assertions.assertEquals(name, key.stringValue("name"), "name");
            Assertions.assertEquals("k", key.stringValue("kind"), "kind");
            Assertions.assertEquals("t", key.stringValue("type"), "type");
          });

      // Close (dir will be deleted)
      CloseHelper.quietClose(metricsRecorder);

      // Advance for timeout overdue
      advanceClock(RESOLUTION * 10);
      metricsReaderAgent.doWork();
      assertEquals(State.CLEANUP, metricsReaderAgent.state(), "metricsReaderAgent.state");

      // Advance for retry overdue
      advanceClock(RESOLUTION * 10);
      metricsReaderAgent.doWork();
      assertEquals(State.READ_METRICS, metricsReaderAgent.state(), "metricsReaderAgent.state");

      // Advance for retry overdue
      advanceClock(RESOLUTION * 10);
      metricsReaderAgent.doWork();
      assertEquals(State.CLEANUP, metricsReaderAgent.state(), "metricsReaderAgent.state");

      // Restart
      metricsRecorder =
          MetricsRecorder.launch(
              new MetricsRecorder.Context()
                  .useAgentInvoker(true)
                  .epochClock(epochClock)
                  .dirDeleteOnShutdown(true));
      histogram =
          metricsRecorder.newHistogram(
              keyFlyweight ->
                  keyFlyweight
                      .tagsCount(3)
                      .stringValue("name", name)
                      .stringValue("kind", "k")
                      .stringValue("type", "t"),
              HIGHEST_TRACKABLE_VALUE,
              CONVERSION_FACTOR,
              RESOLUTION);

      // Advance for retry overdue
      advanceClock(RESOLUTION * 10);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();
      assertEquals(State.READ_METRICS, metricsReaderAgent.state(), "metricsReaderAgent.state");

      // Advance for retry overdue
      advanceClock(RESOLUTION * 10);
      metricsRecorder.agentInvoker().invoke();
      metricsReaderAgent.doWork();
      assertEquals(State.READ_METRICS, metricsReaderAgent.state(), "metricsReaderAgent.state");
    }
  }

  private void advanceClock(long step) {
    epochClock.advance(step);
  }

  private static class MetricsHandlerImpl implements MetricsHandler {

    long timestamp = -1;
    Key key;
    Histogram accumulated;
    Histogram distinct;
    long highestTrackableValue = -1;
    double conversionFactor = -1;

    @Override
    public void onHistogram(
        long timestamp,
        DirectBuffer keyBuffer,
        int keyOffset,
        int keyLength,
        Histogram accumulated,
        Histogram distinct,
        long highestTrackableValue,
        double conversionFactor) {
      this.timestamp = timestamp;
      this.key = new KeyCodec().decodeKey(keyBuffer, keyOffset);
      this.accumulated = accumulated;
      this.distinct = distinct;
      this.highestTrackableValue = highestTrackableValue;
      this.conversionFactor = conversionFactor;
    }

    void reset() {
      timestamp = -1;
      key = null;
      accumulated = null;
      distinct = null;
      highestTrackableValue = -1;
      conversionFactor = -1;
    }

    void assertHasRead() {
      assertTrue(timestamp > 0);
    }

    void assertName(String name) {
      assertNotNull(key, "key");
      assertEquals(name, key.stringValue("name"), "name");
    }

    void assertKey(Consumer<Key> consumer) {
      consumer.accept(key);
    }
  }
}
