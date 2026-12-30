# DataStream wirings for the generated MEOS facades

This package supplies thin, generic wrappers of the Flink DataStream API
around the `org.mobilitydb.meos.MeosOps*` facades, which the build generates
from the MEOS catalog. A wiring serves one **tier**, a way a call uses the
stream: on each event alone, with a state per key, over a window, or on a pair
of events.

| Tier | Wiring class(es) here |
|---|---|
| `stateless` | [`MeosStatelessMap`](MeosStatelessMap.java) (generic `MapFunction`) · [`MeosStatelessFilter`](MeosStatelessFilter.java) (generic `FilterFunction`) |
| `bounded-state` | [`MeosBoundedStateMap`](MeosBoundedStateMap.java) (generic `KeyedProcessFunction` with `ValueState<byte[]>` per key — state crosses the operator boundary as MEOS-WKB/WKT bytes so checkpoints/rescaling/savepoints are safe; raw `Pointer` never leaves the JVM-local operator instance) |
| `windowed` | [`MeosWindowedAggregate`](MeosWindowedAggregate.java) (generic `ProcessWindowFunction`; window-close-only aggregation; no MEOS handles persist across window boundaries) |
| `cross-stream` | [`MeosCrossStreamJoin`](MeosCrossStreamJoin.java) (generic `ProcessJoinFunction` over `KeyedStream.intervalJoin(other)`; time-bounded match window; same-key pairing) |
| `io-meta` | covered transitively by the stateless wirings (no state, no window) |
| `sequence-only` | none: a function that builds a whole sequence throws an `UnsupportedOperationException` in the facades |

Each wiring takes a serializable lambda that calls a generated method, so it
serves every method of its tier with no registration per method.

A null event follows the rule of MobilityDB for a NULL value, and no lambda
receives one. Where the events are rows, in the bounded-state tier, a null event
is skipped and the state stays as it is. Where the event is an argument, a map
answers null, a filter drops the event and a join emits nothing. A window of
Flink holds no null event and raises an error on one, so a program drops the
null events before its window, with `stream.filter(Objects::nonNull)`.

## Flink SQL

These wirings serve programs over the DataStream API. In Flink SQL the
functions carry their MobilityDB names and need no wiring:
[SQL_README.md](../../../../../../../../../SQL_README.md) shows how to load
and call them.

## How a generated MEOS call becomes a Flink operator

The pattern is the same across all four tiers:

```java
// 1. Pick the generated method
boolean overlap = MeosOpsFreeCore.overlaps_tbox_tbox(boxA, boxB);

// 2. Wrap it with the wiring of its tier, here stateless
MeosStatelessFilter<TboxPair> filter = new MeosStatelessFilter<>(
    pair -> MeosOpsFreeCore.overlaps_tbox_tbox(pair.a, pair.b));

// 3. Apply to the DataStream
DataStream<TboxPair> overlapping = stream.filter(filter);
```

`MeosOpsRuntime`, generated with the facades, initialises MEOS once per
JVM and holds `MEOS_AVAILABLE`. Without libmeos, or with
`-Dmobilityflink.meos.enabled=false`, every generated method throws an
`UnsupportedOperationException` that says so.

## End-to-end runnable demo

[`demo/MeosWiringsDemoJob.java`](demo/MeosWiringsDemoJob.java) walks
through a 3-stage DataStream pipeline using two of the generated
facades wired through `MeosStatelessMap` + `MeosStatelessFilter`:

1. Parse a stream of TBox WKT strings via
   `MeosOpsTBox.tbox_in` (io-meta, no state).
2. Filter to those overlapping a fixed query box via
   `MeosOpsFreeCore.overlaps_tbox_tbox` (stateless predicate).
3. Serialize each survivor to hex-WKB via
   `MeosOpsTBox.tbox_as_hexwkb` (io-meta, no state).

Run with:

```bash
mvn -q exec:java \
    -Dexec.mainClass=org.mobilitydb.flink.meos.wirings.demo.MeosWiringsDemoJob \
    -Dmobilityflink.meos.enabled=true
```

Output (expected): two `overlapping-tbox-hex` lines (the two input
boxes that overlap the query box), one disjoint box dropped, one
`MeosWirings stateless tier demo` job completion line.

## Coexistence with `berlinmod.MEOSBridge`

`berlinmod.MEOSBridge` is the hand-written bridge of the nine BerlinMOD
queries. The wirings here take any generated method.
