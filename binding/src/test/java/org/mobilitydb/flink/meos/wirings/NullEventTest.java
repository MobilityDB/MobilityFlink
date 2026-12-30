/*****************************************************************************
 *
 * This MobilityDB code is provided under The PostgreSQL License.
 * Copyright (c) 2020-2026, Université libre de Bruxelles and MobilityDB
 * contributors
 *
 * Permission to use, copy, modify, and distribute this software and its
 * documentation for any purpose, without fee, and without a written
 * agreement is hereby granted, provided that the above copyright notice and
 * this paragraph and the following two paragraphs appear in all copies.
 *
 * IN NO EVENT SHALL UNIVERSITE LIBRE DE BRUXELLES BE LIABLE TO ANY PARTY FOR
 * DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
 * LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS DOCUMENTATION,
 * EVEN IF UNIVERSITE LIBRE DE BRUXELLES HAS BEEN ADVISED OF THE POSSIBILITY
 * OF SUCH DAMAGE.
 *
 * UNIVERSITE LIBRE DE BRUXELLES SPECIFICALLY DISCLAIMS ANY WARRANTIES,
 * INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
 * AND FITNESS FOR A PARTICULAR PURPOSE. THE SOFTWARE PROVIDED HEREUNDER IS ON
 * AN "AS IS" BASIS, AND UNIVERSITE LIBRE DE BRUXELLES HAS NO OBLIGATIONS TO
 * PROVIDE MAINTENANCE, SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.
 *
 *****************************************************************************/

package org.mobilitydb.flink.meos.wirings;

import functions.GeneratedFunctions;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import jnr.ffi.Pointer;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.windows.GlobalWindow;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.mobilitydb.meos.MeosOpsRuntime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A null event in each wiring, by the rule of MobilityDB for a NULL value: a row is skipped and an
 * argument answers null. No lambda below tests its event, so one that received a null would fail.
 */
class NullEventTest {

    private static final String NULL = "null";

    /** The events under one key, a null for each one named so. */
    private static KeyedStream<String, Integer> events(String... values) {
        assertTrue(MeosOpsRuntime.MEOS_AVAILABLE);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        return env.fromData(values).map(v -> v.equals(NULL) ? null : v).returns(Types.STRING)
            .keyBy(v -> 1, Types.INT);
    }

    private static List<String> collected(DataStream<String> s)
            throws Exception {
        List<String> out = new ArrayList<>();
        try (CloseableIterator<String> it = s.executeAndCollect()) {
            it.forEachRemaining(out::add);
        }
        return out;
    }

    /** The union of the sets of integers. */
    private static Pointer union(Pointer prior, String event) {
        Pointer set = GeneratedFunctions.intset_in(event.trim());
        return prior == null ? set : GeneratedFunctions.union_set_set(prior, set);
    }

    @Test
    void theFoldSkipsANullEvent() throws Exception {
        assertEquals(List.of("{1}", "{1, 2}"), collected(events(NULL, "{1}", NULL, "{2}", NULL).process(
            new MeosBoundedStateMap<Integer, String, String>(
                set -> GeneratedFunctions.set_out(set, 0).getBytes(StandardCharsets.UTF_8),
                bytes -> GeneratedFunctions.intset_in(new String(bytes, StandardCharsets.UTF_8)),
                (prior, event) -> {
                    Pointer set = union(prior, event);
                    return new MeosBoundedStateMap.MeosStep<>(set, GeneratedFunctions.set_out(set, 0));
                })).returns(Types.STRING)));
    }

    @Test
    void theWindowReadsTheEventsLeftByTheFilterOfTheNullOnes() throws Exception {
        assertEquals(List.of("{1, 2}"), collected(events("{1}", NULL, "{2}", NULL).filter(Objects::nonNull)
            .keyBy(v -> 1, Types.INT).countWindow(2).process(
                new MeosWindowedAggregate<Integer, String, String, GlobalWindow>((window, in, ctx) -> {
                    Pointer set = null;
                    for (String event : in) {
                        set = union(set, event);
                    }
                    return GeneratedFunctions.set_out(set, 0);
                })).returns(Types.STRING)));
    }

    @Test
    void theJoinEmitsNothingForANullSide() throws Exception {
        WatermarkStrategy<String> atZero =
            WatermarkStrategy.<String>forMonotonousTimestamps().withTimestampAssigner((e, t) -> 0L);
        KeyedStream<String, Integer> events =
            events("{1}", NULL).assignTimestampsAndWatermarks(atZero).keyBy(v -> 1, Types.INT);
        assertEquals(List.of("{1}{1}"), collected(events.intervalJoin(events)
            .between(Duration.ZERO, Duration.ZERO)
            .process(new MeosCrossStreamJoin<String, String, String>((l, r, ctx) -> l.trim() + r.trim()))
            .returns(Types.STRING)));
    }

    @Test
    void anArgumentAnswersNull() throws Exception {
        MeosStatelessMap<String, String> map =
            new MeosStatelessMap<>(e -> GeneratedFunctions.set_out(GeneratedFunctions.intset_in(e), 0));
        assertEquals("{1, 2}", map.map("{2, 1}"));
        assertNull(map.map(null));

        MeosStatelessFilter<String> filter = new MeosStatelessFilter<>(e -> !e.isEmpty());
        assertTrue(filter.filter("{1}"));
        assertFalse(filter.filter(null));
        assertFalse(MeosStatelessFilter.<String>fromIntPredicate(e -> e.length()).filter(null));
    }
}
