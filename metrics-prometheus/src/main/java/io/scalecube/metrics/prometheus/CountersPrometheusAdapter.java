package io.scalecube.metrics.prometheus;

import static io.scalecube.metrics.MetricNames.sanitizeName;
import static io.scalecube.metrics.prometheus.PrometheusLabels.formatLabels;
import static io.scalecube.metrics.prometheus.PrometheusLabels.toTags;

import io.scalecube.metrics.CounterDescriptor;
import io.scalecube.metrics.CountersHandler;
import io.scalecube.metrics.KeyCodec;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Adapter that translates counters (backed by {@link org.agrona.concurrent.status.AtomicCounter})
 * into the Prometheus text exposition format. Counters are being updated via the {@link
 * CountersHandler} interface and exposed to Prometheus by implementing the {@link PrometheusWriter}
 * contract.
 */
public class CountersPrometheusAdapter implements CountersHandler, PrometheusWriter {

  private final Map<String, String> tags;

  private final KeyCodec keyCodec = new KeyCodec();
  private final AtomicReference<List<CounterDescriptor>> counterDescriptorsReference =
      new AtomicReference<>();

  /**
   * Constructor.
   *
   * @param tags (optional)
   */
  public CountersPrometheusAdapter(Map<String, String> tags) {
    this.tags = tags;
  }

  @Override
  public void accept(long timestamp, List<CounterDescriptor> counterDescriptors) {
    counterDescriptorsReference.set(List.copyOf(counterDescriptors));
  }

  @Override
  public void write(OutputStreamWriter writer) throws IOException {
    final var counterDescriptors = counterDescriptorsReference.get();
    if (counterDescriptors == null) {
      return;
    }

    for (var descriptor : counterDescriptors) {
      final var key = keyCodec.decodeKey(descriptor.keyBuffer(), 0);
      final var name = descriptor.label() != null ? descriptor.label() : key.stringValue("name");
      if (name != null) {
        writer
            .append(sanitizeName(name))
            .append(formatLabels(toTags(tags, key)))
            .append(" ")
            .append(String.valueOf(descriptor.value()))
            .append("\n");
      }
    }
  }
}
