# MobilityDB types and functions in Flink SQL

The `binding` module gives Flink SQL the types and the functions of MobilityDB under their
MobilityDB names. The surface is generated from the MEOS-API catalog, as
[GENERATION.md](GENERATION.md) states, so it holds every type family MobilityDB has, and the
[MobilityDB manual](https://mobilitydb.github.io/MobilityDB/master/) documents each function.
This page shows how to call them. `SqlReadmeTest` runs every example and compares its rows with
those printed below it.

## Loading the functions

With the binding jar on the classpath, a session of the SQL Client, of the SQL Gateway or of a
table environment loads the functions as a module:

```sql
LOAD MODULE mobilitydb;
```

A Java program may register them in its table environment instead:

```java
org.mobilitydb.flink.sql.MobilityFlinkSql.registerAll(tEnv);
```

## Reading and writing values

`<type>FromText` reads a value from its text and `asText` writes it. A column holds the value
itself, and a query calls `asText` to display it.

A name that Flink's own functions or its parser hold carries the class of its argument in front:
`spanLower`, `tboxOverlaps`, `floatRound`.

## Spans

```sql
CREATE TEMPORARY VIEW spans AS
SELECT id, floatspanFromText(txt) AS s
FROM (VALUES (1, '[1, 3.5]'), (2, '(2, 6)')) AS v(id, txt);

SELECT id, spanLower(s), spanUpper(s), width(s), spanContains(s, CAST(2 AS DOUBLE))
FROM spans
ORDER BY id;
```

```text
1 | 1.0 | 3.5 | 2.5 | true
2 | 2.0 | 6.0 | 4.0 | false
```

Two spans are related and measured by the functions of their pair. Their union is a set of spans,
since two spans may be apart:

```sql
SELECT spanOverlaps(a.s, b.s), spanDistance(a.s, b.s), asText(spanUnion(a.s, b.s))
FROM spans a, spans b
WHERE a.id = 1 AND b.id = 2;
```

```text
true | 0.0 | {[1, 6)}
```

The aggregate `extent` answers the smallest span that holds those of all rows:

```sql
SELECT asText(extent(s)) FROM spans;
```

```text
[1, 6)
```

## Boxes of numbers and time

A `tbox` has a span of values, a span of time or both.

```sql
CREATE TEMPORARY VIEW tboxes AS
SELECT id, tboxFromText(txt) AS b
FROM (VALUES
  (1, 'TBOXFLOAT XT([0, 10),[2020-06-01, 2020-06-05])'),
  (2, 'TBOXFLOAT XT([8, 15),[2020-06-04, 2020-06-08])')) AS v(id, txt);

SELECT id, hasX(b), hasT(b), xMin(b), xMax(b), asText(floatspan(b))
FROM tboxes
ORDER BY id;
```

```text
1 | true | true | 0.0 | 10.0 | [0, 10)
2 | true | true | 8.0 | 15.0 | [8, 15)
```

```sql
SELECT tboxOverlaps(a.b, b.b), tboxContains(a.b, b.b), asText(tboxIntersection(a.b, b.b))
FROM tboxes a, tboxes b
WHERE a.id = 1 AND b.id = 2;
```

```text
true | false | TBOXFLOAT XT([8, 10),[2020-06-04 00:00:00+00, 2020-06-05 00:00:00+00])
```

```sql
SELECT asText(extent(b)) FROM tboxes;
```

```text
TBOXFLOAT XT([0, 15),[2020-06-01 00:00:00+00, 2020-06-08 00:00:00+00])
```

## Boxes of space and time

An `stbox` has two or three dimensions of space, a span of time or both.

```sql
CREATE TEMPORARY VIEW stboxes AS
SELECT id, stboxFromText(txt) AS b
FROM (VALUES
  (1, 'STBOX XT(((1.5,2.5),(3.5,4.5)),[2020-06-01, 2020-06-05])'),
  (2, 'STBOX XT(((3,4),(6,7)),[2020-06-04, 2020-06-08])')) AS v(id, txt);

SELECT id, hasX(b), hasZ(b), hasT(b), xMin(b), yMin(b), asText(getSpace(b))
FROM stboxes
ORDER BY id;
```

```text
1 | true | false | true | 1.5 | 2.5 | STBOX X((1.5,2.5),(3.5,4.5))
2 | true | false | true | 3.0 | 4.0 | STBOX X((3,4),(6,7))
```

```sql
SELECT stboxOverlaps(a.b, b.b), asText(getSpace(expandSpace(a.b, CAST(1 AS DOUBLE))))
FROM stboxes a, stboxes b
WHERE a.id = 1 AND b.id = 2;
```

```text
true | STBOX X((0.5,1.5),(4.5,5.5))
```

## Temporal numbers

A `tint` or a `tfloat` is a number that changes over time.

```sql
CREATE TEMPORARY VIEW trips AS
SELECT id, tfloatFromText(txt) AS speed
FROM (VALUES
  (1, '[1@2020-06-01, 3@2020-06-02, 2@2020-06-03]'),
  (2, '[5@2020-06-01, 5@2020-06-03]')) AS v(id, txt);

SELECT id, numInstants(speed), minValue(speed), maxValue(speed), twAvg(speed)
FROM trips
ORDER BY id;
```

```text
1 | 3 | 1.0 | 3.0 | 2.25
2 | 2 | 5.0 | 5.0 | 5.0
```

The operators of MobilityDB are functions, over a number or over another temporal number, which
is synchronized with the first:

```sql
SELECT asText(tAdd(speed, CAST(2 AS DOUBLE))), asText(tMul(speed, CAST(2 AS DOUBLE)))
FROM trips
WHERE id = 1;
```

```text
[3@2020-06-01 00:00:00+00, 5@2020-06-02 00:00:00+00, 4@2020-06-03 00:00:00+00] | [2@2020-06-01 00:00:00+00, 6@2020-06-02 00:00:00+00, 4@2020-06-03 00:00:00+00]
```

```sql
SELECT asText(tAdd(a.speed, b.speed))
FROM trips a, trips b
WHERE a.id = 1 AND b.id = 2;
```

```text
[6@2020-06-01 00:00:00+00, 8@2020-06-02 00:00:00+00, 7@2020-06-03 00:00:00+00]
```

The aggregate `tAvg` answers the average of the rows at each instant, as a set of sequences, since
the rows may leave gaps in time:

```sql
SELECT asText(tAvg(speed)) FROM trips;
```

```text
{[3@2020-06-01 00:00:00+00, 4@2020-06-02 00:00:00+00, 3.5@2020-06-03 00:00:00+00]}
```

## Notes

- A literal such as `2.5` is a `DECIMAL` in Flink SQL, and `CAST(2.5 AS DOUBLE)` states the type
  of a function that takes a float.
- An aggregate over an unbounded stream emits its answer again as rows arrive. Its last row is the
  answer over all of them.
