package io.scalecube.metrics.prometheus;

import static io.scalecube.metrics.MetricNames.sanitizeName;
import static io.scalecube.metrics.prometheus.PrometheusLabels.formatLabels;
import static io.scalecube.metrics.prometheus.PrometheusLabels.toTags;

import io.scalecube.metrics.Key;
import io.scalecube.metrics.KeyCodec;
import io.scalecube.metrics.MetricsHandler;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.HdrHistogram.Histogram;
import org.agrona.DirectBuffer;

/**
 * Adapter that translates metrics (histograms, tps values) into the Prometheus text exposition
 * format. Metrics are being updated via the {@link MetricsHandler} interface and exposed to
 * Prometheus by implementing the {@link PrometheusWriter} contract.
 *
 * <p>Per histogram only the exposed values (percentiles, max, count of the distinct histogram) are
 * kept, computed when the histogram arrives, histograms themselves are not retained. Updates and
 * {@link #write(OutputStreamWriter)} may run on different threads.
 */
public class MetricsPrometheusAdapter implements MetricsHandler, PrometheusWriter {

  private static final double[] PERCENTILES =
      new double[] {
        10.0, // lower quantile – distribution shape
        50.0, // median
        90.0, // upper user experience
        95.0, // soft SLA
        99.0, // hard SLA
        99.5, // early jitter detection
        99.9, // jitter tail
        99.99, // rare stall detection
        99.999 // ghost-stall detection
      };

  private final Map<String, String> tags;

  private final KeyCodec keyCodec = new KeyCodec();
  private final Map<Key, HistogramItem> histograms = new ConcurrentHashMap<>();
  private final Map<Key, TpsItem> tpsValues = new ConcurrentHashMap<>();

  /**
   * Constructor.
   *
   * @param tags (optional)
   */
  public MetricsPrometheusAdapter(Map<String, String> tags) {
    this.tags = tags;
  }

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
    final var key = keyCodec.decodeKey(keyBuffer, keyOffset);
    final var name = key.stringValue("name");
    if (name != null) {
      final var percentileValues = new long[PERCENTILES.length];
      for (int i = 0; i < PERCENTILES.length; i++) {
        percentileValues[i] = distinct.getValueAtPercentile(PERCENTILES[i]);
      }
      histograms.put(
          key,
          new HistogramItem(
              name,
              toTags(tags, key),
              percentileValues,
              distinct.getMaxValue(),
              distinct.getTotalCount(),
              conversionFactor));
    }
  }

  @Override
  public void onTps(
      long timestamp, DirectBuffer keyBuffer, int keyOffset, int keyLength, long value) {
    final var key = keyCodec.decodeKey(keyBuffer, keyOffset);
    final var name = key.stringValue("name");
    if (name != null) {
      tpsValues.put(key, new TpsItem(name, toTags(tags, key), value));
    }
  }

  @Override
  public void write(OutputStreamWriter writer) throws IOException {
    for (var histogramItem : histograms.values()) {
      writeHistogram(writer, histogramItem);
    }
    for (var tpsItem : tpsValues.values()) {
      writeTps(writer, tpsItem);
    }
  }

  private static void writeHistogram(OutputStreamWriter writer, HistogramItem histogramItem)
      throws IOException {
    final var name = histogramItem.name();
    final var conversionFactor = histogramItem.conversionFactor();
    final var tags = histogramItem.tags();

    // Percentile
    for (int i = 0; i < PERCENTILES.length; i++) {
      writer
          .append(sanitizeName(name))
          .append(formatLabels(addTag(tags, "p", formatPercentile(PERCENTILES[i]))))
          .append(" ")
          .append(String.valueOf(histogramItem.percentileValues()[i] * conversionFactor))
          .append("\n");
    }

    // Max
    writer
        .append(sanitizeName(name))
        .append(formatLabels(addTag(tags, "p", "max")))
        .append(" ")
        .append(String.valueOf(histogramItem.maxValue() * conversionFactor))
        .append("\n");

    // Count
    writer
        .append(sanitizeName(name + "_count"))
        .append(formatLabels(tags))
        .append(" ")
        .append(String.valueOf(histogramItem.totalCount()))
        .append("\n");
  }

  private static void writeTps(OutputStreamWriter writer, TpsItem tpsItem) throws IOException {
    final var name = tpsItem.name();
    final var tags = tpsItem.tags();
    final var value = tpsItem.value();

    writer
        .append(sanitizeName(name))
        .append(formatLabels(tags))
        .append(" ")
        .append(String.valueOf(value))
        .append("\n");
  }

  private static LinkedHashMap<String, String> addTag(
      Map<String, String> tags, String name, String value) {
    final var map = new LinkedHashMap<>(tags);
    map.put(name, value);
    return map;
  }

  private static String formatPercentile(double value) {
    if (value == Math.floor(value)) {
      return String.valueOf((int) value);
    } else {
      return String.valueOf(value);
    }
  }

  private record HistogramItem(
      String name,
      Map<String, String> tags,
      long[] percentileValues,
      long maxValue,
      long totalCount,
      double conversionFactor) {}

  private record TpsItem(String name, Map<String, String> tags, long value) {}
}
