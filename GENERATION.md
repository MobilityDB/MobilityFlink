# MobilityFlink generation

MobilityFlink is a projection of the MEOS-API catalog (`meos-idl.json`), derived from MobilityDB
master, onto Flink, through the JMEOS jar (the JVM FFI projection of the catalog) rather than the
catalog directly. This document states the rule every MobilityDB binding follows, as MobilityDB's
[`doc/contributing/generation/BINDINGS.md`](https://github.com/MobilityDB/MobilityDB/blob/master/doc/contributing/generation/BINDINGS.md)
writes it, and how MobilityFlink meets each part of it.

## The generators

- `tools/codegen_jvm.py --engine flink` writes the `org.mobilitydb.meos.MeosOps*` 1:1 forwarder
  facades the streaming processors consume, and `tools/codegen_jvm.py --engine flink-sql` the
  MobilityDB SQL surface for Flink SQL, from the same catalog and jar. JMEOS owns the generator and
  this repository stages it: `tools/codegen_jvm.py` is gitignored here, copied in by the refresh
  chain and by CI from the JMEOS checkout, exactly as the catalog is. Every symbol the generator emits
  is a call into the `functions.GeneratedFunctions` that jar carries. MobilitySpark and MobilityKafka
  stage the same file from the same place.
- The facades. `--engine flink` emits a facade for **every** function on the bundled JMEOS
  `functions.GeneratedFunctions` surface, grouped by the MEOS-API catalog object model: one
  `MeosOps<Class>` per object-model class plus one `MeosOpsFree<Header>` per source header for the
  free functions, with a shared `MeosOpsRuntime` that probes libmeos once per JVM. Each forwarder
  carries a runtime guard: functions whose catalog return type is sequence-typed (build a whole
  `TSequence`/`SeqSet`, inherently non-streamable) throw `UnsupportedOperationException`; all others
  forward to `GeneratedFunctions` behind the `MEOS_AVAILABLE` probe. The class/role/header are read
  straight from the catalog's `objectModel`, and the sequence check from `returnType.canonical`, with
  no separate classifier. The facades are emitted at build time and are not committed: Maven
  `generate-sources` runs `tools/codegen_jvm.py --engine flink` into `target/generated-facades`, and
  `build-helper` adds it as a source root.
- The Flink SQL surface. `--engine flink-sql` emits one Flink function per SQL name the catalog states
  (a signature's `sqlName`, else the function's `@sqlfn`), each overload an `eval` method, and one RAW
  type per MEOS value type the signatures use. A MEOS value crosses Flink as the serialized form its
  catalog codec writes, its WKB bytes where the catalog states the byte codec of its type, hex WKB
  where it states only a WKB decoder and an `asHexWKB` encoder, and text otherwise, never as a native
  pointer, so Flink can copy, checkpoint and group it. The serializer writes the length of the form
  and its bytes, so a value of any size crosses. A SQL array argument stands for the C array the
  catalog pairs with a count (`shape.inputArrays`), and the eval passes the length of the Flink array
  as that count. A signature whose types the surface cannot carry (`Datum`, aggregate state, an array
  element with no codec) is skipped and counted in the generator's report.

  An aggregate of the catalog's `aggregates` section is one Flink `AggregateFunction` per SQL name,
  each overload an `accumulate` method, run from the public MEOS function of each role the aggregate
  states: the transition folds a value into the state, the combine joins two partial states, and the
  final answers the result. The accumulator, `MeosAggState`, holds the bytes of the state, those the
  serialize function writes and the deserialize function reads, or the form the codec of the state's
  type writes (the box of `extent`), never a native pointer. An aggregate is generated when it takes a
  value of a type the surface holds or a base value, each further argument a value, an interval (the
  window of `wCount`), a text (the interpolation of `appendInstantAgg`) or a float. An aggregate
  stating no combine (`appendInstantAgg`, the `w*` window aggregates) folds its gathered rows in the
  order of the start timestamp of its first argument (`temporal_start_timestamptz`). The aggregates
  over rasters (`rasterUnion`, `sameAlignmentAgg`, `summaryStatsAgg`) take a type the surface does not
  hold and are counted in the generator's report. An aggregate whose name a scalar function also
  carries is registered under the name the catalog states for it, `altSqlName` (`mergeAgg`,
  `tMinAgg`, `tAndAgg`), every other one under its own.

  `org.mobilitydb.flink.sql.MobilityFlinkSql.registerAll(tEnv)` registers every function as a
  catalog function under its MobilityDB SQL name. A Flink built-in of the same name (`lower`,
  `round`, `abs`, …) resolves before a catalog function, and a name Flink's parser reserves
  (`overlaps`, `contains`, `union`, …) is written quoted, `` `overlaps`(a, b) ``. Maven
  `generate-sources` runs the engine into `target/generated-sql`, beside the facades.

  A SQL session that runs plain SQL, the SQL Client, the SQL Gateway or a table environment, loads
  the same functions with the binding jar on its classpath:

  ```sql
  LOAD MODULE mobilitydb;
  ```

  `org.mobilitydb.flink.sql.MobilityDBModuleFactory`, named in
  `META-INF/services/org.apache.flink.table.factories.Factory`, answers it with `MobilityDBModule`,
  which holds every function `registerAll` registers, read from that method, under the same names
  and with the same types. A module function is a system function, resolved module by module in the
  order `SHOW MODULES` lists, after the `core` module that `LOAD MODULE` leaves first, so a name
  `core` also holds (`lower`, `round`, `abs`, …) answers with the MobilityDB function once
  `USE MODULES mobilitydb, core` lists the module first. A table environment holding the module may
  also call `registerAll`, and answers alike.
- The inputs. CI stages the master-derived catalog to `tools/meos-idl.json` before the build; the
  catalog is gitignored, not committed. The JMEOS jar is built from JMEOS `main` in CI against that
  catalog and installed as `org.jmeos:meos:1.0`; the generator reads its raw-FFI surface. The
  `libmeos.so` the smoke tests load is built from the same master catalog, so the jar surface, the
  facades and the native library all track master together, with no committed jar or pinned commit
  to drift.

  ```
  MobilityDB @ master
    → provision-meos (MEOS-API/run.py over the MEOS headers)  → meos-idl.json  (the catalog)
    → tools/codegen_jvm.py --engine flink  (full jar surface) → org.mobilitydb.meos.MeosOps* facades
  ```
- `tools/refresh-from-master.sh` runs the whole chain, deriving libmeos and the catalog from
  MobilityDB master, building the JMEOS jar, and regenerating the `MeosOps*` facades, in one command,
  on Ubuntu with a JDK, Maven, CMake and the MEOS build dependencies installed:

  ```bash
  tools/refresh-from-master.sh
  tools/refresh-from-master.sh --mdb ~/src/MobilityDB   # refresh against a local MobilityDB branch
  ```

  It runs the shared `MobilityDB/MEOS-API` `refresh-jvm-chain.sh` over this repo (cloning MEOS-API
  master the first time), which forwards to `refresh-binding.sh`; that stages `tools/codegen_jvm.py`
  and its ledgers from the JMEOS checkout, and all of that script's options pass through. This
  repo's last leg is `tools/refresh.conf`: the `binding` Maven module, the `org.jmeos:meos:1.0` jar
  coordinates, and the `mvn … clean test` command. `generate-sources` runs `tools/codegen_jvm.py
  --engine flink` over the staged `tools/meos-idl.json` and the installed jar, so the facades are
  regenerated by the build itself; `meos.lib.dir` is where the smoke tests find `libmeos.so`. The
  chain's per-leg commands, which `refresh-binding.sh` composes, are in `MEOS-API/GENERATION.md`
  (`provision-meos.sh`) and JMEOS's `codegen/GENERATION.md` (`regen-from-catalog.sh`).

## The rule, part by part

1. **A binding binds every catalog function of an enabled family.** The `MeosOps*` facades carry
   every portable name of the functions they forward but those JMEOS's
   `tools/facade-portable-gaps.txt` lists, and the Flink SQL surface reaches every public SQL function
   but those its `tools/sql-surface-gaps.txt` lists; CI stages both ledgers beside the generator and
   the poms pass them as `--gaps`, so a name a surface drops and its ledger does not list fails the
   build.
2. **A binding has two layers.** The JMEOS jar is the low-level layer; the facades and the SQL
   surface leave out the functions of the `meos_internal` group.
3. **A function is declared from its catalog signature.** In the JMEOS jar, which binds every
   function through JNR by its symbol; this repository reads no header.
4. **A binding generates from the catalog of the MEOS it builds against.** CI derives the catalog and
   libmeos from one MobilityDB commit and builds the JMEOS jar against them.
5. **A binding's object layer is generated from the catalog's object model.** The facades are grouped
   by the catalog's object model, one `MeosOps<Class>` per class of it and one `MeosOpsFree<Header>`
   per header for the free functions.

## What is written by hand

Beside the generated surfaces, MobilityFlink registers its own functions, `mobilityflinkVersion` and
`mobilityflinkFullVersion` (`org.mobilitydb.flink.sql.MobilityFlinkVersion`), which
`tools/codegen_jvm.py --engine flink-sql --binding MobilityFlink` generates from the binding's name
and the project version the build writes into `mobilityflink/version.properties`. Its streaming
operators (`org.mobilitydb.flink.meos.wirings`) and the `MobilityDBModule` that loads the SQL surface
are written by hand, and the sole hand-written class under `org.mobilitydb.meos` is
`MeosSetSetJoin`, in the benchmark module.
