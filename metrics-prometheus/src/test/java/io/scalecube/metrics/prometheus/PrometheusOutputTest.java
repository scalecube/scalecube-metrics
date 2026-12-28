package io.scalecube.metrics.prometheus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sun.management.UnixOperatingSystemMXBean;
import com.sun.net.httpserver.HttpServer;
import io.scalecube.metrics.CounterDescriptor;
import io.scalecube.metrics.KeyFlyweight;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.lang.management.ManagementFactory;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;
import org.HdrHistogram.Histogram;
import org.agrona.ExpandableArrayBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PrometheusOutputTest {

  private final Locale defaultLocale = Locale.getDefault();
  private HttpServer server;

  @BeforeEach
  void beforeEach() {
    Locale.setDefault(Locale.GERMANY);
  }

  @AfterEach
  void afterEach() {
    Locale.setDefault(defaultLocale);
    if (server != null) {
      server.stop(0);
    }
  }

  @Test
  void writesHistogram() throws IOException {
    final var histogram = new Histogram(1_000_000_000L, 3);
    histogram.recordValue(400);
    final var key = key("latency", "a\nb\\c\"d");

    final var adapter = new MetricsPrometheusAdapter(null);
    adapter.onHistogram(
        1, key.buffer(), 0, key.length(), histogram, histogram, 1_000_000_000L, 1e-9);

    final var lines = write(adapter).split("\n");
    assertEquals(11, lines.length, "9 percentiles, max, count");
    for (int i = 0; i < 10; i++) {
      final var line = lines[i];
      assertTrue(line.contains("foo=\"a\\nb\\\\c\\\"d\""), line);
      final var value = Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
      assertEquals(400e-9, value, 1e-12, line);
    }
    assertEquals("latency_count{foo=\"a\\nb\\\\c\\\"d\"} 1", lines[10]);
  }

  @Test
  void writesTps() throws IOException {
    final var key = key("tps", "a\nb");
    final var adapter = new MetricsPrometheusAdapter(null);
    adapter.onTps(1, key.buffer(), 0, key.length(), 100500);
    assertEquals("tps{foo=\"a\\nb\"} 100500\n", write(adapter));
  }

  @Test
  void writesCounter() throws IOException {
    final var adapter = new CountersPrometheusAdapter(null);
    adapter.accept(
        1, List.of(new CounterDescriptor(1, 0, 100500, key("orders", "a\nb").buffer(), "orders")));
    assertEquals("orders{foo=\"a\\nb\"} 100500\n", write(adapter));
  }

  @Test
  void addsConstantTags() throws IOException {
    final var tags = Map.of("appName", "app", "foo", "overridden");
    final var key = key("orders", "bar");

    final var metricsAdapter = new MetricsPrometheusAdapter(tags);
    metricsAdapter.onTps(1, key.buffer(), 0, key.length(), 1);
    assertLabels(Set.of("app_name=\"app\"", "foo=\"bar\""), write(metricsAdapter));

    final var countersAdapter = new CountersPrometheusAdapter(tags);
    countersAdapter.accept(1, List.of(new CounterDescriptor(1, 0, 1, key.buffer(), "orders")));
    assertLabels(Set.of("app_name=\"app\"", "foo=\"bar\""), write(countersAdapter));
  }

  private static void assertLabels(Set<String> expected, String line) {
    final var labels = line.substring(line.indexOf('{') + 1, line.indexOf('}'));
    assertEquals(expected, Set.of(labels.split(",")), line);
  }

  @Test
  void respondsWithMetricsOfAllWriters() throws IOException {
    final var connection = get(writer -> writer.append("a 1\n"), writer -> writer.append("b 2\n"));
    assertEquals(200, connection.getResponseCode());
    try (var body = new GZIPInputStream(connection.getInputStream())) {
      assertEquals("a 1\nb 2\n", new String(body.readAllBytes(), StandardCharsets.UTF_8));
    }
  }

  @Test
  void respondsWithErrorWhenWriterFails() throws IOException {
    final var connection =
        get(
            writer -> writer.append("a 1\n"),
            writer -> {
              throw new IllegalStateException("test");
            });
    assertEquals(500, connection.getResponseCode());
  }

  @Test
  void closesConnectionWhenClientDisconnects() throws Exception {
    final var os = ManagementFactory.getOperatingSystemMXBean();
    assumeTrue(os instanceof UnixOperatingSystemMXBean, "needs count of open file descriptors");
    final var unix = (UnixOperatingSystemMXBean) os;

    final var requested = new Semaphore(0);
    final var disconnected = new Semaphore(0);
    startServer(
        writer -> {
          requested.release();
          disconnected.acquireUninterruptibly();
          writer.append("a 1\n");
        });

    final int requests = 50;
    final long before = unix.getOpenFileDescriptorCount();
    for (int i = 0; i < requests; i++) {
      try (var socket = new Socket()) {
        socket.connect(server.getAddress());
        socket
            .getOutputStream()
            .write("GET /metrics HTTP/1.1\r\nHost: test\r\n\r\n".getBytes(StandardCharsets.UTF_8));
        assertTrue(requested.tryAcquire(5, TimeUnit.SECONDS), "request not handled");
        socket.setSoLinger(true, 0); // close with a reset
      } finally {
        disconnected.release();
      }
    }

    // Half of the requests leaves room for descriptors opened by the JVM itself
    final long limit = before + requests / 2;
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (unix.getOpenFileDescriptorCount() >= limit && System.nanoTime() < deadline) {
      Thread.sleep(50);
    }
    final long after = unix.getOpenFileDescriptorCount();
    assertTrue(after < limit, "open file descriptors: " + before + " -> " + after);
  }

  private HttpURLConnection get(PrometheusWriter... writers) throws IOException {
    startServer(writers);
    final var uri = URI.create("http://localhost:" + server.getAddress().getPort() + "/metrics");
    return (HttpURLConnection) uri.toURL().openConnection();
  }

  private void startServer(PrometheusWriter... writers) throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/metrics", new PrometheusMetricsHandler(writers));
    server.start();
  }

  private static KeyFlyweight key(String name, String foo) {
    return new KeyFlyweight()
        .wrap(new ExpandableArrayBuffer(), 0)
        .tagsCount(2)
        .stringValue("name", name)
        .stringValue("foo", foo);
  }

  private static String write(PrometheusWriter prometheusWriter) throws IOException {
    final var output = new ByteArrayOutputStream();
    try (var writer = new OutputStreamWriter(output, StandardCharsets.UTF_8)) {
      prometheusWriter.write(writer);
    }
    return output.toString(StandardCharsets.UTF_8);
  }
}
