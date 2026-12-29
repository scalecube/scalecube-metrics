package io.scalecube.metrics;

import static org.agrona.concurrent.status.CountersReader.COUNTER_LENGTH;
import static org.agrona.concurrent.status.CountersReader.DEFAULT_TYPE_ID;

import java.nio.ByteBuffer;
import java.util.function.Consumer;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.CountersManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Allocates {@link AtomicCounter} objects with custom metadata and name using {@link
 * CountersManager}.
 */
public class CounterAllocator {

  private static final Logger LOGGER = LoggerFactory.getLogger(CounterAllocator.class);

  private static final AtomicCounter NOOP =
      new AtomicCounter(new UnsafeBuffer(ByteBuffer.allocateDirect(COUNTER_LENGTH)), 0);

  /**
   * Fallback that logs a warning and returns a shared no-op counter. For counters whose id or value
   * is read back, use a fallback that throws.
   */
  public static final Fallback NOOP_FALLBACK =
      (typeId, name, consumer, e) -> {
        LOGGER.warn(
            "Using no-op counter, its value will not be published: typeId={}, name={}, cause: {}",
            typeId,
            name,
            e.toString());
        return NOOP;
      };

  private final CountersManager countersManager;
  private final Fallback fallback;

  private final ExpandableArrayBuffer nameBuffer = new ExpandableArrayBuffer();
  private final ExpandableArrayBuffer keyBuffer = new ExpandableArrayBuffer();
  private final KeyFlyweight keyFlyweight = new KeyFlyweight();

  /**
   * Constructor. Uses {@link #NOOP_FALLBACK} when allocation fails.
   *
   * @param countersManager countersManager
   */
  public CounterAllocator(CountersManager countersManager) {
    this(countersManager, NOOP_FALLBACK);
  }

  /**
   * Constructor.
   *
   * @param countersManager countersManager
   * @param fallback provides a counter when allocation fails, e.g. the counters buffer is full
   */
  public CounterAllocator(CountersManager countersManager, Fallback fallback) {
    this.countersManager = countersManager;
    this.fallback = fallback;
  }

  /**
   * Allocates new {@link AtomicCounter} by calling {@link CountersManager#newCounter(int,
   * DirectBuffer, int, int, DirectBuffer, int, int)}.
   *
   * @param name name
   * @param consumer consumer for {@link KeyFlyweight} (optional)
   * @return newly allocated {@link AtomicCounter}
   */
  public AtomicCounter newCounter(String name, Consumer<KeyFlyweight> consumer) {
    return newCounter(DEFAULT_TYPE_ID, name, consumer);
  }

  /**
   * Allocates new {@link AtomicCounter} by calling {@link CountersManager#newCounter(int,
   * DirectBuffer, int, int, DirectBuffer, int, int)}.
   *
   * @param typeId typeId
   * @param name name
   * @param consumer consumer for {@link KeyFlyweight} (optional)
   * @return newly allocated {@link AtomicCounter}
   */
  public AtomicCounter newCounter(int typeId, String name, Consumer<KeyFlyweight> consumer) {
    keyFlyweight.wrap(keyBuffer, 0).tagsCount(0); // drops tags of the previous counter
    final var nameLength = nameBuffer.putStringWithoutLengthAscii(0, name);
    if (consumer != null) {
      consumer.accept(keyFlyweight.wrap(keyBuffer, 0));
    }
    try {
      return countersManager.newCounter(
          typeId,
          keyFlyweight.buffer(),
          keyFlyweight.offset(),
          keyFlyweight.length(),
          nameBuffer,
          0,
          nameLength);
    } catch (Exception e) {
      return fallback.newCounter(typeId, name, consumer, e);
    }
  }

  /**
   * Provides a counter when {@link CountersManager} fails to allocate one, e.g. the counters buffer
   * is full. May throw instead, then the caller of {@code newCounter} gets the exception.
   *
   * <p>Used by {@link CounterAllocator} and {@link ConcurrentCounters}, {@link #NOOP_FALLBACK} by
   * default. {@link PropertiesRegistry} uses one that throws.
   */
  @FunctionalInterface
  public interface Fallback {

    /**
     * Returns the counter to use instead of the one that was not allocated.
     *
     * @param typeId typeId
     * @param name name
     * @param consumer consumer for {@link KeyFlyweight} (optional)
     * @param cause allocation error
     * @return counter
     */
    AtomicCounter newCounter(
        int typeId, String name, Consumer<KeyFlyweight> consumer, Exception cause);
  }
}
