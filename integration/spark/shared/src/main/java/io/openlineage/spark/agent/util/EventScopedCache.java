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
 * timeout executor's threads, so the scope is passed into each callable with {@link #scoped}
 * rather than kept on the listener thread alone.
 */
public final class EventScopedCache {

  private static final ThreadLocal<EventScopedCache> CURRENT = new ThreadLocal<>();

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
   * cached, so a failed or empty load is retried by the next caller.
   */
  @SuppressWarnings("unchecked")
  public static <T> T computeIfAbsent(Object key, Supplier<T> loader) {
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

  /** Builds a cache key from parts compared by value, such as a catalog and an identifier. */
  public static Object key(Object... parts) {
    return new Key(parts);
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
