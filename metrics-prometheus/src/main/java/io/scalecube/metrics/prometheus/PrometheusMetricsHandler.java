package io.scalecube.metrics.prometheus;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.ByteArrayOutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.zip.GZIPOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * HTTP handler that serializes registered {@link PrometheusWriter} instances into the Prometheus
 * text exposition format. The handler responds to {@code GET /metrics} requests with the current
 * snapshot of metrics, compressed with GZIP, and encoded in UTF-8. It delegates the actual metric
 * serialization to the provided {@link PrometheusWriter} instances. On error, the handler responds
 * with HTTP 500.
 */
public class PrometheusMetricsHandler implements HttpHandler {

  private static final Logger LOGGER = LoggerFactory.getLogger(PrometheusMetricsHandler.class);

  private final List<PrometheusWriter> prometheusWriters;

  /**
   * Constructor.
   *
   * @param prometheusWriters prometheusWriters
   */
  public PrometheusMetricsHandler(PrometheusWriter... prometheusWriters) {
    this(Arrays.asList(prometheusWriters));
  }

  /**
   * Constructor.
   *
   * @param prometheusWriters prometheusWriters
   */
  public PrometheusMetricsHandler(List<PrometheusWriter> prometheusWriters) {
    this.prometheusWriters = prometheusWriters;
  }

  @Override
  public void handle(HttpExchange exchange) {
    try {
      // Written in full before the response starts, so that an error results in HTTP 500
      final var body = new ByteArrayOutputStream();
      try (var writer =
          new OutputStreamWriter(new GZIPOutputStream(body), StandardCharsets.UTF_8)) {
        for (var prometheusWriter : prometheusWriters) {
          prometheusWriter.write(writer);
        }
      }

      final var responseHeaders = exchange.getResponseHeaders();
      responseHeaders.set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
      responseHeaders.set("Content-Encoding", "gzip");
      // Not body.size(): with a fixed length JDK leaks the socket if the client has disconnected
      exchange.sendResponseHeaders(200, 0);
      try (var outputStream = exchange.getResponseBody()) {
        body.writeTo(outputStream);
      }
    } catch (Exception e) {
      if (isBrokenPipe(e)) {
        LOGGER.warn("Broken pipe occurred while sending metrics (client likely closed connection)");
        return;
      }
      LOGGER.warn("Exception occurred", e);
      try {
        exchange.sendResponseHeaders(500, -1);
      } catch (Exception ex) {
        // ignore
      }
    }
  }

  private static boolean isBrokenPipe(Throwable e) {
    if (e instanceof java.io.IOException && e.getMessage() != null) {
      return e.getMessage().toLowerCase().contains("broken pipe");
    }
    return e.getCause() != null && isBrokenPipe(e.getCause());
  }
}
