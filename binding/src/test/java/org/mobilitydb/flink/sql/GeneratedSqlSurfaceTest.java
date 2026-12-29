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

package org.mobilitydb.flink.sql;

import functions.GeneratedFunctions;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mobilitydb.flink.sql.functions.TAvg;
import org.mobilitydb.flink.sql.types.TFloat;
import org.mobilitydb.flink.sql.types.TGeomPoint;
import org.mobilitydb.flink.sql.types.TInt;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the generated Flink SQL surface end to end against libmeos: each query plans against
 * the generated functions, executes on a Flink mini-cluster and reads back its answer. The
 * temporal value is a two-instant float sequence spanning two days in UTC, carried as the
 * hex WKB its generated type writes, against a libmeos on the load path.
 */
class GeneratedSqlSurfaceTest {

    private static TableEnvironment tEnv;
    private static String hexLiteral;
    private static String tfloat;

    @BeforeAll
    static void init() {
        String hex = TFloat.encode(GeneratedFunctions.tfloat_in(
                "[1@2020-01-01 00:00:00+00, 3@2020-01-03 00:00:00+00]")).toString();
        hexLiteral = "'" + hex + "'";
        tfloat = "tfloatFromHexWKB(" + hexLiteral + ")";
        tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        MobilityFlinkSql.registerAll(tEnv);
    }

    /** Every row the query emits; a grouped query's last row is its final answer. */
    private static List<Row> rows(String sql) throws Exception {
        List<Row> out = new ArrayList<>();
        try (CloseableIterator<Row> it = tEnv.executeSql(sql).collect()) {
            it.forEachRemaining(out::add);
        }
        return out;
    }

    private static Object scalar(String sql) throws Exception {
        return rows(sql).get(0).getField(0);
    }

    @Test
    void accessorsReadTheValue() throws Exception {
        assertEquals(2, scalar("SELECT numInstants(" + tfloat + ")"));
        assertEquals(1.0, scalar("SELECT startValue(" + tfloat + ")"));
    }

    @Test
    void overloadsResolveByArgumentType() throws Exception {
        assertEquals(3.0, scalar("SELECT startValue(tAdd(" + tfloat + ", 2.0))"));
        assertEquals(2, scalar("SELECT numInstants(tAdd(" + tfloat + ", " + tfloat + "))"));
    }

    @Test
    void aDecimalReachesTheOverloadTakingAFloat() throws Exception {
        // PostgreSQL's tbox(numeric) is the box of the number as a float, which a decimal
        // reaches here by Flink's implicit cast to the overload taking a double, as the
        // literal 1.5 does
        Row r = rows("SELECT asText(tbox(CAST(1.5 AS DOUBLE))), "
                + "asText(tbox(CAST(1.5 AS DECIMAL(2,1)))), asText(tbox(1.5))").get(0);
        assertEquals("TBOXFLOAT X([1.5, 1.5])", r.getField(0));
        assertEquals(r.getField(0), r.getField(1));
        assertEquals(r.getField(0), r.getField(2));
    }

    @Test
    void timeValuesCrossAsFlinkTypes() throws Exception {
        assertEquals(Duration.ofHours(48), scalar("SELECT duration(" + tfloat + ")"));
        assertEquals(Instant.parse("2020-01-01T00:00:00Z"),
                scalar("SELECT startTimestamp(" + tfloat + ")"));
        assertEquals(Instant.parse("2020-01-02T00:00:00Z"),
                scalar("SELECT startTimestamp(shiftTime(" + tfloat + ", INTERVAL '1' DAY))"));
        assertEquals(1, scalar("SELECT numInstants(atTime(" + tfloat
                + ", TO_TIMESTAMP_LTZ(1577836800000, 3)))"));
    }

    @Test
    void constructorsTakeFlinkScalars() throws Exception {
        String inst = "tfloat(CAST(1.5 AS DOUBLE), TO_TIMESTAMP_LTZ(1577836800000, 3))";
        assertEquals(1, scalar("SELECT numInstants(" + inst + ")"));
        assertEquals(1.5, scalar("SELECT startValue(" + inst + ")"));
        assertEquals(Instant.parse("2020-01-01T00:00:00Z"), scalar("SELECT startTimestamp(" + inst + ")"));
    }

    @Test
    void textConstructorsAndOutput() throws Exception {
        String box = (String) scalar(
                "SELECT asText(tboxFromText('TBOXFLOAT XT([1, 2],[2020-01-01, 2020-01-02])'))");
        assertTrue(box.startsWith("TBOXFLOAT XT([1, 2]"), box);
    }

    @Test
    void theClassPrefixedNameIsCalledUnquoted() throws Exception {
        assertEquals(true, scalar(
                "SELECT spanOverlaps(floatspanFromText('[1, 3]'), floatspanFromText('[2, 4]'))"));
    }

    @Test
    void aBuiltinNameStaysTheBuiltinsAndMeosTakesTheClassName() throws Exception {
        assertThrows(Exception.class, () -> scalar("SELECT lower(floatspanFromText('[1, 3]'))"));
        assertThrows(Exception.class,
                () -> scalar("SELECT default_database.`lower`(floatspanFromText('[1, 3]'))"));
        assertEquals(1.0, scalar("SELECT spanLower(floatspanFromText('[1, 3]'))"));
    }

    @Test
    void aTemporalPointTakesAnotherSpatialReferenceSystem() throws Exception {
        // geoTransform is the name of transform over the geo types in Flink and Spark
        String trip = tgeompoint("SRID=4326;[Point(4.35 50.85)@2020-01-01, "
                + "Point(2.35 48.85)@2020-01-02]");
        assertEquals(3035, scalar("SELECT SRID(geoTransform(" + trip + ", 3035))"));
        assertEquals(2, scalar("SELECT numInstants(geoTransform(" + trip + ", 3035))"));
        // the coordinates MobilityDB answers for transform(trip, 3035)
        String text = (String) scalar("SELECT asText(geoTransform(" + trip + ", 3035), 6)");
        assertTrue(text.contains("POINT(3923550.150776 3097410.482363)"), text);
        assertTrue(text.contains("POINT(3760536.822902 2888771.02095)"), text);
    }

    @Test
    void aTemporalPointOverlapsTheExpandedBoxOfAnother() throws Exception {
        // stboxOverlaps is the function of && between a temporal point and a box
        String a = tgeompoint("[Point(0 0)@2020-01-01, Point(0 10)@2020-01-02]");
        String b = tgeompoint("[Point(5 0)@2020-01-01, Point(5 10)@2020-01-02]");
        assertEquals(true, scalar("SELECT stboxOverlaps(" + a + ", expandSpace(" + b + ", 6.0))"));
        assertEquals(false, scalar("SELECT stboxOverlaps(" + a + ", expandSpace(" + b + ", 4.0))"));
    }

    private static String tgeompoint(String text) {
        return "tgeompointFromHexEWKB('"
                + TGeomPoint.encode(GeneratedFunctions.tgeompoint_in(text)).toString() + "')";
    }

    @Test
    void anArgumentLeftToItsNullDefaultIsWhatTheWrapperPasses() throws Exception {
        // tintSeqSetGaps without maxdist splits on time alone (the wrapper's -1.0), and
        // without maxt either it splits on nothing (the wrapper's NULL)
        String instants = "ARRAY[tintFromText('1@2020-01-01'), tintFromText('2@2020-01-02'), "
                + "tintFromText('3@2020-01-05')]";
        assertEquals(2, scalar("SELECT numSequences(tintSeqSetGaps(" + instants
                + ", INTERVAL '1' DAY))"));
        assertEquals(1, scalar("SELECT numSequences(tintSeqSetGaps(" + instants + "))"));
        // tfloatSeq without an interpolation keeps the value's own (the wrapper's
        // INTERP_NONE) and makes an instant a sequence
        assertEquals("Sequence", scalar("SELECT tempSubtype(tfloatSeq("
                + "tfloatFromText('1@2020-01-01')))"));
    }

    @Test
    void anOmittedInterpolationIsTheOneOfTheType() throws Exception {
        // appendInstant and the sequence set constructors without an interpolation take the
        // one the temporal type supports: linear for a tfloat, step for a tint. A linear
        // sequence drops an instant on the line of its neighbours, a step one keeps it.
        String tfloat = "tfloatFromText('[1@2020-01-01, 2@2020-01-02]')";
        String tint = "tintFromText('[1@2020-01-01, 2@2020-01-02]')";
        assertEquals(3, scalar("SELECT numInstants(appendInstant(" + tfloat
                + ", tfloatFromText('5@2020-01-03')))"));
        assertEquals(2, scalar("SELECT numInstants(appendInstant(" + tfloat
                + ", tfloatFromText('3@2020-01-03')))"));
        assertEquals(3, scalar("SELECT numInstants(appendInstant(" + tint
                + ", tintFromText('3@2020-01-03')))"));
        assertEquals("Linear", scalar("SELECT interp(appendInstant(" + tfloat
                + ", tfloatFromText('5@2020-01-03')))"));
        assertEquals("Step", scalar("SELECT interp(appendInstant(" + tint
                + ", tintFromText('3@2020-01-03')))"));
        // a gap of more than a day between instants starts a new sequence
        assertEquals(2, scalar("SELECT numSequences(tintSeqSetGaps(ARRAY["
                + "tintFromText('1@2020-01-01'), tintFromText('2@2020-01-02'), "
                + "tintFromText('3@2020-01-05')], INTERVAL '1' DAY, CAST(100.0 AS DOUBLE)))"));
    }

    @Test
    void arraysCrossAsFlinkArrays() throws Exception {
        assertEquals("{1, 2, 3}", scalar("SELECT asText(setMake(ARRAY[3, 1, 2]))"));
        assertEquals(Instant.parse("2020-01-01T00:00:00Z"), scalar("SELECT startValue(setMake(ARRAY["
                + "TO_TIMESTAMP_LTZ(1577923200000, 3), TO_TIMESTAMP_LTZ(1577836800000, 3)]))"));
        String origin = tgeompoint("[Point(0 0)@2020-01-01, Point(0 0)@2020-01-02]");
        String far = tgeompoint("[Point(3 4)@2020-01-01, Point(3 4)@2020-01-02]");
        String near = tgeompoint("[Point(0 1)@2020-01-01, Point(0 1)@2020-01-02]");
        assertEquals(5.0, scalar("SELECT minDistance(ARRAY[" + origin + "], ARRAY[" + far + "])"));
        assertEquals(1.0, scalar("SELECT minDistance(ARRAY[" + origin + "], ARRAY[" + far + ", "
                + near + "])"));
        assertThrows(Exception.class,
                () -> scalar("SELECT asText(setMake(ARRAY[1, CAST(NULL AS INT)]))"));
        // An array of fixed-size values reaches MEOS as the contiguous C array it reads
        assertEquals("{[1, 3), [5, 7)}", scalar("SELECT asText(spanset(ARRAY["
                + "intspanFromText('[1, 3)'), intspanFromText('[5, 7)')]))"));
        assertEquals(2, scalar("SELECT numValues(setMake(ARRAY[npointFromText('NPoint(1, 0.5)'), "
                + "npointFromText('NPoint(2, 0.3)'), npointFromText('NPoint(1, 0.5)')]))"));
        assertEquals(2, scalar("SELECT numValues(setMake(ARRAY[cbufferFromText('Cbuffer(Point(1 1), 0.5)'), "
                + "cbufferFromText('Cbuffer(Point(2 2), 1)')]))"));
    }

    @Test
    void setReturningRowsUnfoldThroughCrossJoinUnnest() throws Exception {
        // A set-returning function answers its rows as an array, which CROSS JOIN UNNEST
        // unfolds: setUnnest over a set, temporalUnnest over a temporal value. A query states
        // no order of its rows without ORDER BY, so each comparison sorts them first.
        String one = "(VALUES (1)) AS s(x) CROSS JOIN UNNEST(";
        List<Row> elems = rows("SELECT v FROM " + one + "setUnnest(setMake(ARRAY[3, 1, 2]))) AS u(v)");
        assertEquals(List.of(1, 2, 3), elems.stream().map(r -> (Integer) r.getField(0)).sorted().toList());
        // temporalUnnest of a tint: one row per distinct value, with the time it holds that value
        String tint = "tintFromHexWKB('" + TInt.encode(GeneratedFunctions.tint_in(
                "[1@2020-01-01 00:00:00+00, 2@2020-01-02 00:00:00+00, 1@2020-01-03 00:00:00+00]"))
                + "')";
        List<Row> values = rows("SELECT v FROM " + one + "temporalUnnest(" + tint + ")) AS u(v, t)");
        assertEquals(List.of(1, 2), values.stream().map(r -> (Integer) r.getField(0)).sorted().toList());
        // timeSplit by a day from the first instant, the upper border included as in SQL:
        // the fragments of the two days and the instant on the last border
        assertEquals(3, rows("SELECT b FROM " + one + "timeSplit(" + tint + ", INTERVAL '1' DAY, "
                + "TO_TIMESTAMP_LTZ(1577836800000, 3))) AS u(b, f)").size());
        // eDwithinPairs: the index pairs, 1-based, of the trips ever within the distance
        String origin = tgeompoint("[Point(0 0)@2020-01-01, Point(0 0)@2020-01-02]");
        String far = tgeompoint("[Point(3 4)@2020-01-01, Point(3 4)@2020-01-02]");
        String near = tgeompoint("[Point(0 1)@2020-01-01, Point(0 1)@2020-01-02]");
        List<Row> pairs = rows("SELECT i, j FROM " + one + "eDwithinPairs(ARRAY[" + origin
                + "], ARRAY[" + far + ", " + near + "], CAST(2.0 AS DOUBLE))) AS u(i, j)");
        assertEquals(1, pairs.size());
        assertEquals(1, pairs.get(0).getField(0));
        assertEquals(2, pairs.get(0).getField(1));
    }

    /**
     * A call leaving out the time origin answers the one stating the Monday 2000-01-03, the
     * origin of a width of days: '-infinity', the default of the signature in MobilityDB, which
     * reaches MEOS as it is, no Flink timestamp or date stating it.
     */
    @Test
    void aCallLeavingOutTheTimeOriginTakesTheOneOfItsWidth() throws Exception {
        String ts = "TO_TIMESTAMP_LTZ(992390400000, 3)";     // 2001-06-13
        String origin = "TO_TIMESTAMP_LTZ(946857600000, 3)"; // 2000-01-03
        String week = "INTERVAL '7' DAY";
        assertEquals("{2@2020-01-02 00:00:00+00}",
                scalar("SELECT asText(tsample(" + tfloat + ", INTERVAL '2' DAY))"));
        assertEquals("[2001-06-11 00:00:00+00, 2001-06-18 00:00:00+00)",
                scalar("SELECT asText(getBin(" + ts + ", " + week + "))"));
        assertEquals("[2001-06-11, 2001-06-18)",
                scalar("SELECT asText(getBin(DATE '2001-06-13', " + week + "))"));
        String tint = "tintFromHexWKB('" + TInt.encode(GeneratedFunctions.tint_in(
                "[1@2020-01-01 00:00:00+00, 2@2020-01-02 00:00:00+00, 1@2020-01-20 00:00:00+00]"))
                + "')";
        String days = "tfloatFromHexWKB('" + TFloat.encode(GeneratedFunctions.tfloat_in(
                "[1@2020-01-01 00:00:00+00, 20@2020-01-20 00:00:00+00]")) + "')";
        String trip = tgeompoint("[Point(0 0)@2020-01-01, Point(9 9)@2020-01-20]");
        for (String call : new String[] {
                "tsample(" + days + ", " + week, "tprecision(" + days + ", " + week,
                "tprecision(" + ts + ", " + week, "timeBins(" + tint + ", " + week,
                "timeSplit(" + tint + ", " + week, "timeSplit(" + trip + ", " + week,
                "timeBoxes(" + days + ", " + week, "timeBoxes(" + trip + ", " + week,
                "getStboxTimeTile(" + ts + ", " + week, "getTBoxTimeTile(" + ts + ", " + week}) {
            Row r = rows("SELECT " + call + ", " + origin + "), " + call + ")").get(0);
            assertNotNull(r.getField(0), call);
            assertTrue(Row.of(r.getField(0)).equals(Row.of(r.getField(1))), call + " " + r);
        }
    }

    @Test
    void valuesGroupAcrossAShuffle() throws Exception {
        List<Row> r = rows("SELECT startValue(v), COUNT(*) FROM (SELECT tfloatFromHexWKB(h) AS v"
                + " FROM (VALUES (" + hexLiteral + "), (" + hexLiteral + ")) AS s(h)) GROUP BY v");
        Row last = r.get(r.size() - 1);
        assertEquals(1.0, last.getField(0));
        assertEquals(2L, last.getField(1));
    }

    /**
     * The text of an aggregate over the values, the last row a grouped query emits in env, read
     * as #rows reads the rows of tEnv; the twin of MobilitySpark's GeneratedSqlSurfaceTest
     * aggregate.
     */
    private static String aggregate(TableEnvironment env, String agg, String in, String... values)
            throws Exception {
        return aggregateCall(env, agg + "(v)", in, values);
    }

    /** The text of the aggregate call over the values v, as #aggregate reads one of one argument. */
    private static String aggregateCall(TableEnvironment env, String call, String in, String... values)
            throws Exception {
        StringBuilder rows = new StringBuilder();
        for (String v : values) {
            rows.append(rows.length() == 0 ? "" : ", ").append("('").append(v).append("')");
        }
        List<Row> out = new ArrayList<>();
        try (CloseableIterator<Row> it = env.executeSql("SELECT asText(" + call + ") FROM (SELECT "
                + in + "(s) AS v FROM (VALUES " + rows + ") AS t(s))").collect()) {
            it.forEachRemaining(out::add);
        }
        return (String) out.get(out.size() - 1).getField(0);
    }

    @Test
    void windowAggregatesAnswerWhatMobilityDBAnswers() throws Exception {
        // What MobilityDB answers for the same window aggregate over the same values and a window
        // of one day with the time zone set to UTC, in a streaming job and in a batch job of two
        // phases, the twin of MobilitySpark's test.
        TableEnvironment batch = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        batch.getConfig().set("table.optimizer.agg-phase-strategy", "TWO_PHASE");
        MobilityFlinkSql.registerAll(batch);
        String day = "(v, INTERVAL '1' DAY)";
        String[] tints = {"[1@2001-01-01 00:00:00+00, 2@2001-01-03 00:00:00+00]",
                          "[3@2001-01-02 00:00:00+00, 4@2001-01-04 00:00:00+00]"};
        for (TableEnvironment env : new TableEnvironment[] {tEnv, batch}) {
            assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, 3@2001-01-03 00:00:00+00, "
                + "3@2001-01-04 00:00:00+00], (2@2001-01-04 00:00:00+00, 1@2001-01-05 00:00:00+00]}",
                aggregateCall(env, "wCount" + day, "tintFromText", tints));
            assertEquals("{[1@2001-01-01 00:00:00+00, 3@2001-01-02 00:00:00+00, 4@2001-01-04 00:00:00+00, "
                + "4@2001-01-05 00:00:00+00]}",
                aggregateCall(env, "wMax" + day, "tintFromText", tints));
            assertEquals("Interp=Step;{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, "
                + "3@2001-01-04 00:00:00+00], (3.5@2001-01-04 00:00:00+00, 4@2001-01-05 00:00:00+00]}",
                aggregateCall(env, "wAvgAgg" + day, "tintFromText", tints));
            assertEquals("{[1@2001-01-01 00:00:00+00, 1@2001-01-02 00:00:00+00], "
                + "[3@2001-01-03 00:00:00+00, 3@2001-01-04 00:00:00+00]}",
                aggregateCall(env, "wSum" + day, "tfloatFromText",
                              "{1@2001-01-01 00:00:00+00, 3@2001-01-03 00:00:00+00}"));
        }
    }

    @Test
    void appendAggregatesAnswerWhatMobilityDBAnswersOrderedByTime() throws Exception {
        // What MobilityDB answers for the same aggregate over the same values ordered by their
        // start timestamp, with the time zone set to UTC, in a streaming job and in a batch job of
        // two phases, the twin of MobilitySpark's test. The query states the order of the rows, as
        // a MobilityDB caller writes appendInstant(v ORDER BY startTimestamp(v)): the aggregate
        // folds the rows in the order it receives them.
        TableEnvironment batch = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        batch.getConfig().set("table.optimizer.agg-phase-strategy", "TWO_PHASE");
        MobilityFlinkSql.registerAll(batch);
        for (TableEnvironment env : new TableEnvironment[] {tEnv, batch}) {
            assertEquals("[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, 3@2001-01-03 00:00:00+00]",
                appendCall(env, "appendInstantAgg(v)", "tintFromText",
                    "3@2001-01-03 00:00:00+00", "1@2001-01-01 00:00:00+00", "2@2001-01-02 00:00:00+00"));
            assertEquals("{1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, 3@2001-01-03 00:00:00+00}",
                appendCall(env, "appendInstantAgg(v, 'discrete')", "tfloatFromText",
                    "3@2001-01-03 00:00:00+00", "1@2001-01-01 00:00:00+00", "2@2001-01-02 00:00:00+00"));
            assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00], [5@2001-01-03 00:00:00+00], "
                + "[6@2001-01-05 00:00:00+00]}",
                appendCall(env, "appendInstantAgg(v, 'linear', 1.5, INTERVAL '1' DAY)", "tfloatFromText",
                    "6@2001-01-05 00:00:00+00", "1@2001-01-01 00:00:00+00", "5@2001-01-03 00:00:00+00",
                    "2@2001-01-02 00:00:00+00"));
            assertEquals("{[t@2001-01-01 00:00:00+00, f@2001-01-02 00:00:00+00], [f@2001-01-05 00:00:00+00]}",
                appendCall(env, "appendInstantAgg(v, 'step', INTERVAL '1' DAY)", "tboolFromText",
                    "f@2001-01-05 00:00:00+00", "t@2001-01-01 00:00:00+00", "f@2001-01-02 00:00:00+00"));
            assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00], "
                + "[2@2001-01-03 00:00:00+00, 2@2001-01-04 00:00:00+00], "
                + "[3@2001-01-05 00:00:00+00, 4@2001-01-06 00:00:00+00]}",
                appendCall(env, "appendSequenceAgg(v)", "tintFromText",
                    "[3@2001-01-05 00:00:00+00, 4@2001-01-06 00:00:00+00]",
                    "[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00]",
                    "[2@2001-01-03 00:00:00+00, 2@2001-01-04 00:00:00+00]"));
            // Two values at one timestamp are refused, as MobilityDB refuses them in any order.
            Exception e = assertThrows(Exception.class, () -> appendCall(env, "appendInstantAgg(v)",
                "tintFromText", "1@2001-01-01 00:00:00+00", "2@2001-01-01 00:00:00+00"));
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            assertTrue(String.valueOf(root.getMessage()).contains("different value at their common timestamp"),
                String.valueOf(root.getMessage()));
        }
    }

    /** The text of an append aggregate call over the values v, given out of time order, the
     * query stating the order of the rows by their start timestamp, since a grouped call in Flink
     * states none: a batch job through the window the aggregate runs over, a streaming job, whose
     * window orders only by a time attribute, by the order its rows arrive in, the values then
     * reaching it in time order. */
    private static String appendCall(TableEnvironment env, String call, String in, String... values)
            throws Exception {
        if (env == tEnv) {
            String[] arrived = values.clone();
            Arrays.sort(arrived, Comparator.comparing((String v) -> v.substring(v.indexOf('@') + 1)));
            return aggregateCall(env, call, in, arrived);
        }
        StringBuilder rows = new StringBuilder();
        for (String v : values) {
            rows.append(rows.length() == 0 ? "" : ", ").append("('").append(v).append("')");
        }
        List<Row> out = new ArrayList<>();
        try (CloseableIterator<Row> it = env.executeSql("SELECT asText(a) FROM (SELECT " + call
                + " OVER (ORDER BY startTimestamp(v) ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
                + " AS a, startTimestamp(v) AS k FROM (SELECT " + in + "(s) AS v FROM (VALUES " + rows
                + ") AS t(s))) ORDER BY k DESC LIMIT 1").collect()) {
            it.forEachRemaining(out::add);
        }
        return (String) out.get(0).getField(0);
    }

    /** The text of an aggregate over the SQL literals given, as #aggregateCall reads one over
     * typed values. */
    private static String baseAggregate(TableEnvironment env, String agg, String... values)
            throws Exception {
        StringBuilder rows = new StringBuilder();
        for (String v : values) {
            rows.append(rows.length() == 0 ? "" : ", ").append("(").append(v).append(")");
        }
        List<Row> out = new ArrayList<>();
        try (CloseableIterator<Row> it = env.executeSql("SELECT asText(" + agg + "(v)) FROM (VALUES "
                + rows + ") AS t(v)").collect()) {
            it.forEachRemaining(out::add);
        }
        return (String) out.get(out.size() - 1).getField(0);
    }

    @Test
    void baseValueAggregatesAnswerWhatMobilityDBAnswers() throws Exception {
        // What MobilityDB answers for the same aggregate over the same values with the time zone
        // set to UTC, in a streaming job and in a batch job of two phases, the twin of
        // MobilitySpark's test; day1, day2 and day3 are three consecutive days at UTC.
        TableEnvironment batch = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        batch.getConfig().set("table.optimizer.agg-phase-strategy", "TWO_PHASE");
        MobilityFlinkSql.registerAll(batch);
        String day1 = "TO_TIMESTAMP_LTZ(978307200000, 3)";
        String day2 = "TO_TIMESTAMP_LTZ(978393600000, 3)";
        String day3 = "TO_TIMESTAMP_LTZ(978480000000, 3)";
        for (TableEnvironment env : new TableEnvironment[] {tEnv, batch}) {
            assertEquals("{1, 2, 3}", baseAggregate(env, "setUnionAgg", "3", "1", "2", "1"));
            assertEquals("{10, 20, 30}", baseAggregate(env, "setUnionAgg",
                "CAST(30 AS BIGINT)", "CAST(10 AS BIGINT)", "CAST(20 AS BIGINT)"));
            assertEquals("{1.5, 2.5}", baseAggregate(env, "setUnionAgg",
                "CAST(2.5 AS DOUBLE)", "CAST(1.5 AS DOUBLE)", "CAST(2.5 AS DOUBLE)"));
            assertEquals("{\"a\", \"b\"}", baseAggregate(env, "setUnionAgg", "'b'", "'a'", "'b'"));
            assertEquals("{2001-01-01, 2001-01-03}", baseAggregate(env, "setUnionAgg",
                "DATE '2001-01-03'", "DATE '2001-01-01'"));
            assertEquals("{\"2001-01-01 00:00:00+00\", \"2001-01-03 00:00:00+00\"}",
                baseAggregate(env, "setUnionAgg", day3, day1));
            assertEquals("[1, 4)", baseAggregate(env, "extent", "3", "1", "2"));
            assertEquals("[10, 31)", baseAggregate(env, "extent", "CAST(30 AS BIGINT)", "CAST(10 AS BIGINT)"));
            assertEquals("[1.5, 2.5]", baseAggregate(env, "extent", "CAST(2.5 AS DOUBLE)", "CAST(1.5 AS DOUBLE)"));
            assertEquals("[2001-01-01, 2001-01-04)", baseAggregate(env, "extent",
                "DATE '2001-01-03'", "DATE '2001-01-01'"));
            assertEquals("[2001-01-01 00:00:00+00, 2001-01-03 00:00:00+00]",
                baseAggregate(env, "extent", day3, day1));
            assertEquals("{1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00}",
                baseAggregate(env, "tCount", day2, day1, day2));
        }
    }

    @Test
    void aggregatesAnswerWhatMobilityDBAnswers() throws Exception {
        // What MobilityDB answers for the same aggregate over the same values with the time zone
        // set to UTC, in a streaming job folding each value into the bytes of the state, and in
        // a batch job of two phases, whose global phase combines the partial states the local
        // one writes: the skip lists of tCount, tAvg and tCentroid as taggstate_serialize writes
        // them, the set and span set of the unions as setstate_serialize and
        // spansetstate_serialize write them, and the box of extent as its WKB.
        TableEnvironment batch = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        batch.getConfig().set("table.optimizer.agg-phase-strategy", "TWO_PHASE");
        MobilityFlinkSql.registerAll(batch);
        for (TableEnvironment env : new TableEnvironment[] {tEnv, batch}) {
            assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00, "
                + "3@2001-01-03 00:00:00+00], (2@2001-01-03 00:00:00+00, 2@2001-01-04 00:00:00+00], "
                + "(1@2001-01-04 00:00:00+00, 1@2001-01-05 00:00:00+00]}",
                aggregate(env, "tCount", "tintFromText",
                          "[1@2001-01-01 00:00:00+00, 2@2001-01-03 00:00:00+00]",
                          "[3@2001-01-02 00:00:00+00, 4@2001-01-04 00:00:00+00]",
                          "[5@2001-01-03 00:00:00+00, 5@2001-01-05 00:00:00+00]"));
            assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00), "
                + "[2.5@2001-01-02 00:00:00+00, 3.5@2001-01-03 00:00:00+00], "
                + "(4@2001-01-03 00:00:00+00, 5@2001-01-04 00:00:00+00]}",
                aggregate(env, "tAvg", "tfloatFromText",
                          "[1@2001-01-01 00:00:00+00, 3@2001-01-03 00:00:00+00]",
                          "[3@2001-01-02 00:00:00+00, 5@2001-01-04 00:00:00+00]"));
            assertEquals("{[POINT(1 0)@2001-01-01 00:00:00+00, POINT(3 2)@2001-01-03 00:00:00+00]}",
                aggregate(env, "tCentroid", "tgeompointFromText",
                          "[Point(0 0)@2001-01-01 00:00:00+00, Point(2 2)@2001-01-03 00:00:00+00]",
                          "[Point(2 0)@2001-01-01 00:00:00+00, Point(4 2)@2001-01-03 00:00:00+00]"));
            assertEquals("{1, 2, 3, 5}",
                aggregate(env, "setUnionAgg", "intsetFromText", "{1, 3}", "{2, 3, 5}"));
            assertEquals("{[1, 5), [7, 8)}",
                aggregate(env, "spanUnionAgg", "intspanFromText", "[1, 3)", "[2, 5)", "[7, 8)"));
            assertEquals("STBOX X((0,1),(2,4))",
                aggregate(env, "extent", "stboxFromText", "STBOX X((1,1),(2,2))", "STBOX X((0,3),(1,4))"));
        }
        // The batch job's one local partition hands its global phase one partial state, so two
        // partial states are joined here as a global phase joins those of two partitions, the
        // second read back from the bytes its serializer writes for the exchange.
        TAvg avg = new TAvg();
        MeosAggState a = avg.createAccumulator();
        MeosAggState b = avg.createAccumulator();
        avg.accumulate(a, TFloat.encode(GeneratedFunctions.tfloat_in(
                "[1@2001-01-01 00:00:00+00, 3@2001-01-03 00:00:00+00]")));
        avg.accumulate(b, TFloat.encode(GeneratedFunctions.tfloat_in(
                "[3@2001-01-02 00:00:00+00, 5@2001-01-04 00:00:00+00]")));
        MeosAggState.Serializer ser = new MeosAggState.Serializer();
        DataOutputSerializer out = new DataOutputSerializer(64);
        ser.serialize(b, out);
        avg.merge(a, List.of(ser.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()))));
        assertEquals("{[1@2001-01-01 00:00:00+00, 2@2001-01-02 00:00:00+00), "
            + "[2.5@2001-01-02 00:00:00+00, 3.5@2001-01-03 00:00:00+00], "
            + "(4@2001-01-03 00:00:00+00, 5@2001-01-04 00:00:00+00]}",
            GeneratedFunctions.temporal_out(((TFloat) avg.getValue(a)).decode(), 15));
    }

    @Test
    void aValueOfAnySizeCrossesTheSerializer() throws Exception {
        // 20,000 instants, a trajectory of an ordinary day: its WKB is over 64 KB, the most
        // a string write carries. The path zigzags, so no instant is collinear with its
        // neighbours and normalization keeps every one.
        StringBuilder s = new StringBuilder("[");
        for (int i = 0; i < 20000; i++) {
            s.append(i == 0 ? "" : ", ").append("Point(").append(i).append(' ').append(i % 2)
                .append(")@").append(Instant.ofEpochSecond(1577836800L + i));
        }
        TGeomPoint v = TGeomPoint.encode(GeneratedFunctions.tgeompoint_in(s.append(']').toString()));
        assertTrue(v.form.length > 65535, "the value is past a string write");
        TGeomPoint.Serializer ser = new TGeomPoint.Serializer();
        DataOutputSerializer out = new DataOutputSerializer(64);
        ser.serialize(v, out);
        TGeomPoint back = ser.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
        assertEquals(v, back);
        assertEquals(20000, GeneratedFunctions.temporal_num_instants(back.decode()));
    }

    @Test
    void aRasterDerivedByArithmeticIsReadAlongATrip() throws Exception {
        // A 3x3 32BF depth raster in SRID 4326 holding 10, 20, 30 / 40, 50, 60 / 70, 80, 90,
        // as PostGIS's ST_AsHexWKB writes it.
        String depth = "rasterFromHexWKB('0100000100000000000000F03F000000000000F0BF0000000000000000"
            + "000000000000084000000000000000000000000000000000E6100000030003000A000000000000204100"
            + "00A0410000F04100002042000048420000704200008C420000A0420000B442')";
        String trip = "tgeompointFromText('SRID=4326;[POINT(0.5 2.5)@2001-01-01, "
            + "POINT(2.5 2.5)@2001-01-02, POINT(0.5 0.5)@2001-01-03]')";
        // The clearance of a vessel of draught 8.5, as MobilityDB answers rasterValue(trip,
        // depth - 8.5) in its raster regression test.
        assertEquals("Interp=Step;{[1.5@2001-01-01 00:00:00+00, 11.5@2001-01-01 06:00:00+00, "
            + "21.5@2001-01-01 18:00:00+00, 51.5@2001-01-02 06:00:00+00], "
            + "(41.5@2001-01-02 06:00:00+00, 71.5@2001-01-02 18:00:00+00], "
            + "(61.5@2001-01-02 18:00:00+00, 61.5@2001-01-03 00:00:00+00]}",
            scalar("SELECT asText(rasterValue(" + trip + ", rasterSub(" + depth
                + ", CAST(8.5 AS DOUBLE))))"));
        String read = (String) scalar("SELECT asText(rasterValue(" + trip + ", " + depth + "))");
        assertEquals(read, scalar("SELECT asText(rasterValue(" + trip + ", rasterDiv(rasterAdd("
            + depth + ", " + depth + "), CAST(2.0 AS DOUBLE))))"));
        assertEquals(read, scalar("SELECT asText(rasterValue(" + trip + ", rasterDiv(rasterMul("
            + depth + ", " + depth + "), " + depth + ")))"));
    }

    @Test
    void aRasterIsBuiltFromItsPixelsAndItsGrid() throws Exception {
        // A 2x2 16BSI band in SRID 3857 holding 1, -2 / 300, -32768 with nodata -1, its pixels
        // row by row and little-endian.
        String grid = "raster(X'0100FEFF2C010080', 2, 2, CAST(0.0 AS DOUBLE), CAST(2.0 AS DOUBLE), "
            + "CAST(1.0 AS DOUBLE), CAST(-1.0 AS DOUBLE), CAST(0.0 AS DOUBLE), CAST(0.0 AS DOUBLE), "
            + "3857, '16BSI', CAST(-1.0 AS DOUBLE))";
        assertArrayEquals(new byte[] {1, 0, (byte) 0xFE, (byte) 0xFF, 0x2C, 1, 0, (byte) 0x80},
            (byte[]) scalar("SELECT rasterPixels(" + grid + ", 1)"));
        assertEquals("int16", scalar("SELECT rasterBandPixelType(" + grid + ", 1)"));
        assertEquals(-1.0, scalar("SELECT rasterBandNoDataValue(" + grid + ", 1)"));
        assertEquals(3857, scalar("SELECT SRID(" + grid + ")"));
        assertEquals(scalar("SELECT rasterAsHexWKB(" + grid + ", 'NDR')"),
            scalar("SELECT rasterAsHexWKB(raster(rasterPixels(" + grid + ", 1), 2, 2, "
                + "CAST(0.0 AS DOUBLE), CAST(2.0 AS DOUBLE), CAST(1.0 AS DOUBLE), "
                + "CAST(-1.0 AS DOUBLE), CAST(0.0 AS DOUBLE), CAST(0.0 AS DOUBLE), 3857, "
                + "rasterBandPixelType(" + grid + ", 1), rasterBandNoDataValue(" + grid
                + ", 1)), 'NDR')"));
        // The depth raster of aRasterDerivedByArithmeticIsReadAlongATrip, which states no nodata
        // value, rebuilt from what its accessors read.
        String depth = "rasterFromHexWKB('0100000100000000000000F03F000000000000F0BF0000000000000000"
            + "000000000000084000000000000000000000000000000000E6100000030003000A000000000000204100"
            + "00A0410000F04100002042000048420000704200008C420000A0420000B442')";
        assertEquals(scalar("SELECT rasterAsHexWKB(" + depth + ", 'NDR')"),
            scalar("SELECT rasterAsHexWKB(raster(rasterPixels(" + depth + ", 1), rasterWidth("
                + depth + "), rasterHeight(" + depth + "), upperLeftX(" + depth + "), upperLeftY("
                + depth + "), scaleX(" + depth + "), scaleY(" + depth + "), skewX(" + depth
                + "), skewY(" + depth + "), SRID(" + depth + "), rasterBandPixelType(" + depth
                + ", 1)), 'NDR')"));
        // A 4BUI band stores a byte per pixel and reads as uint8, so it is rebuilt as an 8BUI
        // band of the same bytes.
        String georef = "2, 2, CAST(0.0 AS DOUBLE), CAST(2.0 AS DOUBLE), CAST(1.0 AS DOUBLE), "
            + "CAST(-1.0 AS DOUBLE), CAST(0.0 AS DOUBLE), CAST(0.0 AS DOUBLE), 3857";
        String nibbles = "raster(X'01020F00', " + georef + ", '4BUI')";
        assertEquals("uint8", scalar("SELECT rasterBandPixelType(" + nibbles + ", 1)"));
        String rebuilt = "raster(rasterPixels(" + nibbles + ", 1), " + georef
            + ", rasterBandPixelType(" + nibbles + ", 1))";
        assertArrayEquals(new byte[] {1, 2, 15, 0},
            (byte[]) scalar("SELECT rasterPixels(" + rebuilt + ", 1)"));
        // A band of an initial value added to an empty raster, and the band of another raster.
        String empty = "makeEmptyRaster(2, 2, CAST(0.0 AS DOUBLE), CAST(2.0 AS DOUBLE), "
            + "CAST(1.0 AS DOUBLE), CAST(-1.0 AS DOUBLE), CAST(0.0 AS DOUBLE), CAST(0.0 AS DOUBLE), "
            + "3857)";
        String sevens = "addBand(" + empty + ", 1, '8BUI', CAST(7.0 AS DOUBLE))";
        assertArrayEquals(new byte[] {7, 7, 7, 7},
            (byte[]) scalar("SELECT rasterPixels(" + sevens + ", 1)"));
        assertEquals(2, scalar("SELECT numBands(addBand(" + sevens + ", " + sevens + "))"));
        assertEquals(-9999.0, scalar("SELECT rasterBandNoDataValue(addBand(" + empty
            + ", 1, '32BF', CAST(0.0 AS DOUBLE), CAST(-9999.0 AS DOUBLE)), 1)"));
    }

    @Test
    void theRowsAndTheValuesOfARasterAreTheOnesMobilityDBAnswers() throws Exception {
        // The rasters of MobilityDB's raster regression test, each a 32BF band with nodata
        // -9999 built from its pixels, row by row and little-endian, and the answers it states.
        String grid3x3 = "3, 3, CAST(0.0 AS DOUBLE), CAST(3.0 AS DOUBLE), CAST(1.0 AS DOUBLE), "
            + "CAST(-1.0 AS DOUBLE), CAST(0.0 AS DOUBLE), CAST(0.0 AS DOUBLE), 4326, '32BF', "
            + "CAST(-9999.0 AS DOUBLE)";
        String one = "(VALUES (1)) AS s(k) CROSS JOIN UNNEST(";
        // Three regions and a nodata pixel: 1, 1, 2 / 1, 2, 2 / 3, 3, nodata.
        String regions = "raster(X'0000803F0000803F000000400000803F00000040000000400000404000004040"
            + "003C1CC6', " + grid3x3 + ")";
        List<Row> grouped = rows("SELECT COUNT(*), SUM(val), SUM(area(geom)) FROM " + one
            + "dumpAsPolygons(" + regions + ")) AS u(geom, val)");
        Row polygons = grouped.get(grouped.size() - 1);
        assertEquals(3L, polygons.getField(0));
        assertEquals(6.0, polygons.getField(1));
        assertEquals(8.0, polygons.getField(2));
        assertEquals(4, scalar("SELECT CARDINALITY(dumpAsPolygons(" + regions + ", 1, false))"));
        // 1.24, 1.26, nodata / 2, 2, 2 / 3, 1.24, 2: the values 2 and 7 searched.
        String counts = "raster(X'52B89E3FAE47A13F003C1CC60000004000000040000000400000404052B89E3F"
            + "00000040', " + grid3x3 + ")";
        List<Row> searched = rows("SELECT v, c FROM " + one + "valueCount(" + counts + ", 1, true, "
            + "ARRAY[CAST(2.0 AS DOUBLE), CAST(7.0 AS DOUBLE)], CAST(0.0 AS DOUBLE))) AS u(v, c)");
        searched.sort(java.util.Comparator.comparing(r -> (Double) r.getField(0)));
        assertEquals(2, searched.size());
        assertEquals(2.0, searched.get(0).getField(0));
        assertEquals(4, searched.get(0).getField(1));
        assertEquals(7.0, searched.get(1).getField(0));
        assertEquals(0, searched.get(1).getField(1));
        // A 3x2 raster over 2x1 pixels from (10, 20) in SRID 3857: 1.5, nodata, 3 / 4, 5, 6.
        String pixels = "raster(X'0000C03F003C1CC600004040000080400000A0400000C040', 3, 2, "
            + "CAST(10.0 AS DOUBLE), CAST(20.0 AS DOUBLE), CAST(2.0 AS DOUBLE), CAST(-1.0 AS DOUBLE), "
            + "CAST(0.0 AS DOUBLE), CAST(0.0 AS DOUBLE), 3857, '32BF', CAST(-9999.0 AS DOUBLE))";
        List<Row> points = rows("SELECT asHexEWKB(geom), val, x, y FROM " + one + "pixelAsPoints("
            + pixels + ")) AS u(geom, val, x, y)");
        points.sort(java.util.Comparator.comparing((Row r) -> (Integer) r.getField(3))
            .thenComparing(r -> (Integer) r.getField(2)));
        assertEquals(5, points.size());
        assertEquals("0101000020110F000000000000000024400000000000003440",
            ((String) points.get(0).getField(0)).toUpperCase());
        assertEquals(1.5, points.get(0).getField(1));
        assertEquals(List.of(1, 1), List.of(points.get(0).getField(2), points.get(0).getField(3)));
        assertEquals(6.0, points.get(4).getField(1));
        assertEquals(List.of(3, 2), List.of(points.get(4).getField(2), points.get(4).getField(3)));
        // {{1.5,NULL,3},{4,5,6}}, and {{1.5,-9999,3},{4,5,6}} with the nodata pixels kept.
        String values = "dumpValues(" + pixels + ", 1)";
        Row cells = rows("SELECT CARDINALITY(" + values + "), CARDINALITY(" + values + "[1]), "
            + values + "[1][2] IS NULL, " + values + "[1][1], " + values + "[2][3], dumpValues("
            + pixels + ", 1, false)[1][2]").get(0);
        assertEquals(2, cells.getField(0));
        assertEquals(3, cells.getField(1));
        assertEquals(true, cells.getField(2));
        assertEquals(1.5, cells.getField(3));
        assertEquals(6.0, cells.getField(4));
        assertEquals(-9999.0, cells.getField(5));
    }

    @Test
    void anArrayOfTextsOrOfCellsCrossesAsTheCArrayMeosReads() throws Exception {
        // MobilityDB answers 1, true and false over this document and these keys, and sorts
        // the set of the two cells, 8a1fa4418c6ffff first
        String doc = "jsonbFromText('{\"a\":{\"b\":1},\"c\":2}')";
        assertEquals("1", scalar("SELECT asText(jsonbExtractPath(" + doc + ", ARRAY['a', 'b']))"));
        assertEquals(true, scalar("SELECT jsonbExistsAny(" + doc + ", ARRAY['b', 'c'])"));
        assertEquals(false, scalar("SELECT jsonbExistsAll(" + doc + ", ARRAY['b', 'c'])"));
        String cells = "setMake(ARRAY[h3indexFromText('8a1fa44192affff'), "
            + "h3indexFromText('8a1fa4418c6ffff')])";
        assertEquals(2, scalar("SELECT numValues(" + cells + ")"));
        assertEquals("8a1fa4418c6ffff", scalar("SELECT asText(getValues(" + cells + ")[1])"));
    }

    @Test
    void anArrayAsLongAsItsInputAnswersOneValuePerInputValue() throws Exception {
        // MobilityDB rounds the two values to 1.2 and 5.7, one per value of the array
        String rounded = "floatRound(ARRAY[tfloatFromText('1.234@2020-01-01'), "
            + "tfloatFromText('5.678@2020-01-02')], 1)";
        assertEquals(2, scalar("SELECT CARDINALITY(" + rounded + ")"));
        assertEquals(5.7, scalar("SELECT startValue(" + rounded + "[2])"));
    }
}
