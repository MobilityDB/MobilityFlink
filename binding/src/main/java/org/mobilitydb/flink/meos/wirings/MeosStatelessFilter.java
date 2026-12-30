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

import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.RichFilterFunction;

import java.io.Serializable;

/**
 * DataStream wiring for the {@code stateless} streaming tier of the
 * generated {@code org.mobilitydb.meos.MeosOps*} facades — the
 * predicate-shaped sibling of {@link MeosStatelessMap}.
 *
 * <p>Wraps any {@code MeosOps*.f(...)} call that returns {@code boolean}
 * (or {@code int}, 1 for true, as the ever and always predicates of MEOS
 * do) from one event alone as a Flink
 * {@link FilterFunction}. No per-key state; each event filtered
 * independently.
 *
 * <p><b>Typical usage</b>: scalar-predicate filter against the
 * generated {@code MeosOpsFreeCore.overlaps_tbox_tbox}:
 *
 * <pre>{@code
 * DataStream<TbiePair> in = ...;
 * DataStream<TbiePair> overlapping = in.filter(
 *     new MeosStatelessFilter<>(
 *         pair -> MeosOpsFreeCore.overlaps_tbox_tbox(pair.a, pair.b)));
 * }</pre>
 *
 * <p>For a predicate that returns {@code int}, use {@link #fromIntPredicate}:
 *
 * <pre>{@code
 * DataStream<TripRegion> in = ...;
 * DataStream<TripRegion> crossing = in.filter(
 *     MeosStatelessFilter.fromIntPredicate(
 *         pair -> MeosOpsFreeGeo.eintersects_tgeo_geo(pair.trip, pair.region)));
 * }</pre>
 *
 * @param <IN> the record type being filtered
 */
public final class MeosStatelessFilter<IN> extends RichFilterFunction<IN> {

    /** Serializable boolean-returning per-event MEOS predicate. */
    @FunctionalInterface
    public interface MeosPredicate<IN> extends Serializable {
        boolean test(IN event) throws Exception;
    }

    /** Serializable int-returning per-event MEOS predicate (0/1 flag). */
    @FunctionalInterface
    public interface MeosIntPredicate<IN> extends Serializable {
        int test(IN event) throws Exception;
    }

    private final MeosPredicate<IN> predicate;

    public MeosStatelessFilter(MeosPredicate<IN> predicate) {
        this.predicate = predicate;
    }

    /**
     * Adapt an {@code int}-returning generated MEOS predicate (treating
     * non-zero as {@code true}) into a Flink {@code FilterFunction}.
     */
    public static <IN> MeosStatelessFilter<IN> fromIntPredicate(MeosIntPredicate<IN> p) {
        return new MeosStatelessFilter<>(event -> p.test(event) != 0);
    }

    @Override
    public boolean filter(IN event) throws Exception {
        // The predicate of a null event is null, which a filter does not keep, as in SQL
        return event != null && predicate.test(event);
    }
}
