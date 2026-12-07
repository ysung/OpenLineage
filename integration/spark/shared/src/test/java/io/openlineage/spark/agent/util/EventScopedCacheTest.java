/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class EventScopedCacheTest {

  private static final Object KEY = EventScopedCache.key("table", "catalog", "db.t");
  private static final Object OTHER_KEY = EventScopedCache.key("table", "catalog", "db.other");

  @Test
  void loadsOncePerEventAndAgainInTheNextEvent() throws Exception {
    AtomicInteger loads = new AtomicInteger();

    int first =
        new EventScopedCache()
            .scoped(
                () -> {
                  EventScopedCache.computeIfAbsent(KEY, loads::incrementAndGet);
                  return EventScopedCache.computeIfAbsent(KEY, loads::incrementAndGet);
                })
            .call();
    int second =
        new EventScopedCache()
            .scoped(() -> EventScopedCache.computeIfAbsent(KEY, loads::incrementAndGet))
            .call();

    assertThat(first).isEqualTo(1);
    assertThat(second).isEqualTo(2);
  }

  @Test
  void loadsEveryTimeOutsideAnEvent() {
    AtomicInteger loads = new AtomicInteger();

    EventScopedCache.computeIfAbsent(KEY, loads::incrementAndGet);
    EventScopedCache.computeIfAbsent(KEY, loads::incrementAndGet);

    assertThat(loads).hasValue(2);
  }

  @Test
  void pinnedValueAnswersOnlyItsOwnKeyAndOnlyInsideTheBody() throws Exception {
    String seen =
        new EventScopedCache()
            .scoped(
                () -> {
                  String inside =
                      EventScopedCache.withPinned(
                          KEY,
                          "pinned",
                          () ->
                              EventScopedCache.computeIfAbsent(KEY, () -> "loaded")
                                  + "/"
                                  + EventScopedCache.computeIfAbsent(OTHER_KEY, () -> "other"));
                  // The same key, looked up after the body: the pinned value must not have leaked
                  // into the event's cache.
                  return inside + "/" + EventScopedCache.computeIfAbsent(KEY, () -> "loaded");
                })
            .call();

    assertThat(seen).isEqualTo("pinned/other/loaded");
  }

  @Test
  void nestedPinRestoresTheOuterOne() {
    String seen =
        EventScopedCache.withPinned(
            KEY,
            "outer",
            () -> {
              String inner =
                  EventScopedCache.withPinned(
                      OTHER_KEY,
                      "inner",
                      () -> EventScopedCache.computeIfAbsent(OTHER_KEY, () -> "loaded"));
              return inner + "/" + EventScopedCache.computeIfAbsent(KEY, () -> "loaded");
            });

    assertThat(seen).isEqualTo("inner/outer");
    assertThat(EventScopedCache.<String>computeIfAbsent(KEY, () -> "loaded")).isEqualTo("loaded");
  }
}
