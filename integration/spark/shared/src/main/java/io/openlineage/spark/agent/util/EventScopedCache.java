/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.util;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Holds values that may be reused while one OpenLineage event is built, such as catalog table
 * loads, and drops them when the event is done.
 *
 * <p>The cache belongs to the listener, not to the Spark session, so reusing a value never changes
 * what the job's own queries read. An event is built from several callables that may run on the
 * timeout executor's threads, so the scope is passed into each callable with {@link #scoped} rather
 * than kept on the listener thread alone.
 */
public final class EventScopedCache {

  /**
   * Key tag for Iceberg Spark tables loaded for lineage. A string, not a class, so that callers
   * which must not load Iceberg classes can share the key.
   */
  public static final String ICEBERG_SPARK_TABLE = "iceberg-spark-table";

  private static final ThreadLocal<EventScopedCache> CURRENT = new ThreadLocal<>();

  private static final ThreadLocal<Pin> PINNED = new ThreadLocal<>();

  private final Map<Object, Object> values = new ConcurrentHashMap<>();

  /** Wraps a callable so that it runs with this cache as the current scope. */
  public <T> Callable<T> scoped(Callable<T> callable) {
    return () -> {
      EventScopedCache previous = CURRENT.get();
      CURRENT.set(this);
      try {
        return callable.call();
      } finally {
        if (previous == null) {
          CURRENT.remove();
        } else {
          CURRENT.set(previous);
        }
      }
    };
  }

  /**
   * Returns the value cached for {@code key} in the current event, loading it with {@code loader}
   * on first use. Outside an event scope the loader runs every time. Only non-null values are
   * cached, so a failed or empty load is retried by the next caller. A value pinned for {@code key}
   * with {@link #withPinned} is returned first and is not cached.
   */
  @SuppressWarnings("unchecked")
  public static <T> T computeIfAbsent(Object key, Supplier<T> loader) {
    Pin pin = PINNED.get();
    if (pin != null && pin.key.equals(key)) {
      return (T) pin.value;
    }
    EventScopedCache scope = CURRENT.get();
    if (scope == null) {
      return loader.get();
    }
    Object cached = scope.values.get(key);
    if (cached != null) {
      return (T) cached;
    }
    T loaded = loader.get();
    if (loaded != null) {
      scope.values.putIfAbsent(key, loaded);
    }
    return loaded;
  }

  /**
   * Runs {@code body} with {@code value} answering lookups of {@code key} on this thread, then
   * restores whatever was pinned before. The value is never stored in the event's cache, so it is
   * visible only to lookups made inside {@code body}: a caller that already holds the right value
   * for its own lookups can skip the load without handing that value to anyone else.
   */
  public static <T> T withPinned(Object key, Object value, Supplier<T> body) {
    Pin previous = PINNED.get();
    PINNED.set(new Pin(key, value));
    try {
      return body.get();
    } finally {
      if (previous == null) {
        PINNED.remove();
      } else {
        PINNED.set(previous);
      }
    }
  }

  /** Builds a cache key from parts compared by value, such as a catalog and an identifier. */
  public static Object key(Object... parts) {
    return new Key(parts);
  }

  private static final class Pin {
    private final Object key;
    private final Object value;

    private Pin(Object key, Object value) {
      this.key = key;
      this.value = value;
    }
  }

  private static final class Key {
    private final Object[] parts;

    private Key(Object[] parts) {
      this.parts = parts;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Key && java.util.Arrays.equals(parts, ((Key) other).parts);
    }

    @Override
    public int hashCode() {
      return Objects.hash(parts);
    }
  }
}
