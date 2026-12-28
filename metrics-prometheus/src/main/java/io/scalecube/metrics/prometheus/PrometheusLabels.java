package io.scalecube.metrics.prometheus;

import static io.scalecube.metrics.MetricNames.sanitizeName;

import io.scalecube.metrics.Key;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

/** Labels in the Prometheus text exposition format. */
class PrometheusLabels {

  private PrometheusLabels() {
    // Do not instantiate
  }

  static String formatLabels(Map<String, String> labels) {
    if (labels == null || labels.isEmpty()) {
      return "";
    }

    return labels.entrySet().stream()
        .filter(entry -> !"name".equals(entry.getKey()))
        .map(
            entry ->
                sanitizeName(entry.getKey()) + "=\"" + escapeLabelValue(entry.getValue()) + "\"")
        .collect(Collectors.joining(",", "{", "}"));
  }

  private static String escapeLabelValue(String value) {
    // Escape backslashes, quotes and line feeds as per Prometheus spec
    return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
  }

  static Map<String, String> toTags(Map<String, String> tags, Key key) {
    final var allTags = new HashMap<String, String>();
    if (tags != null) {
      allTags.putAll(tags);
    }

    for (var entry : key.tags().entrySet()) {
      final var tagId = entry.getKey();
      final var value = entry.getValue();
      allTags.put(tagId, String.valueOf(value));
    }

    return allTags;
  }
}
