# LanceDB Java Binding

`bindings/java` contains the Gradle project for the UniFFI-based Java binding for LanceDB, modeled after
[SlateDB's `bindings/java`](https://github.com/slatedb/slatedb/tree/main/bindings/java) (see `../../SPEC.md`):
same Gradle layout, same generate-at-build-time approach, same JNA-prefixed native packaging.

This is an **unofficial, hand-drafted binding** — see `../uniffi/README.md` for scope and status. It is not
published by, or affiliated with, the LanceDB project. Before ever running a `publish` task, replace the
placeholder URLs in `lancedb-uniffi/build.gradle`'s `mavenPublishing` block with this repo's own.

The intended published artifact is:

```text
com.lancedb:lancedb-uniffi
```

Generated Java sources live in:

```text
com.lancedb.uniffi
```

## Status: verified against a real build

Unlike the Rust crate this wraps, this Java layer has been generated and exercised end-to-end in the
environment this was drafted in: `cargo build --release` for `lancedb-uniffi`, `uniffi-bindgen-java` against
the resulting `liblancedb_uniffi.dylib`, then a real JUnit run (`connect`, `createTable`/`createEmptyTable`,
`add`, `query`/`queryWithOptions`, `vectorSearch`, `createIndex`/`listIndices`/`dropIndex`, `update`,
`delete`, `dropTable`/`dropAllTables`) — all passing. See `lancedb-uniffi/src/test/java`.

One real limitation surfaced by that run, not a binding bug: **`Connection.renameTable` throws
`Error.NotSupported` on LanceDB OSS** — the underlying `rename_table` call is a LanceDB Cloud/Enterprise-only
feature. The binding passes the call through faithfully; `renameTableIsNotSupportedOnLanceDbOss()` documents
this.

This module is generated bindings plus a small amount of packaging glue:

- UniFFI-generated Java sources are written under `bindings/java/lancedb-uniffi/build/generated/sources/uniffi/java`
- `bindings/java/lancedb-uniffi/build.gradle` and this `README.md` are maintained by hand
- the published jar bundles the `lancedb_uniffi` native library as a JNA-prefixed resource, loaded via
  Java's `java.lang.foreign` (Panama) API — see **Build Prerequisites** below for why that sets the JDK floor

## Add Dependency

Gradle:

```gradle
dependencies {
    implementation("com.lancedb:lancedb-uniffi:<version>")
}
```

Maven:

```xml
<dependency>
  <groupId>com.lancedb</groupId>
  <artifactId>lancedb-uniffi</artifactId>
  <version>&lt;version&gt;</version>
</dependency>
```

## API Model

- `Lancedb.connect(uri)` / `Lancedb.connectWithOptions(uri, options)` open a `Connection`
- `Connection` creates, opens, renames, and drops `Table`s
- `Table` exposes CRUD (`add`/`addWithOptions`, `delete`, `update`/`updateWithOptions`), querying
  (`query`/`queryWithOptions`, `vectorSearch`/`vectorSearchWithOptions`), indexing
  (`createIndex`/`createIndexWithOptions`, `dropIndex`, `listIndices`), and versioning
  (`version`, `checkout`, `checkoutLatest`)
- every async method returns `CompletableFuture`
- rows cross the FFI boundary as JSON object strings, one per row (see `../uniffi/src/convert.rs`); there is
  no Arrow dependency required on the Java side
- `Connection` and `Table` implement `AutoCloseable` and should be closed (or used in a try-with-resources
  block, as in the examples below)
- typed enums with data (`DataType`, `Index`) generate as sealed interfaces with record variants, e.g.
  `new DataType.Vector(4)` or `new Index.IvfPq(DistanceType.L2, null, null)`
- failures surface as typed subclasses of `Error` (`Error.TableNotFound`, `Error.Invalid`,
  `Error.NotSupported`, ...), matching `../uniffi/src/error.rs`

## Basic Example

```java
import com.lancedb.uniffi.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public final class Main {
    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(30, TimeUnit.SECONDS);
    }

    public static void main(String[] args) throws Exception {
        List<SchemaField> schema = List.of(
            new SchemaField("id", new DataType.Int64(), false),
            new SchemaField("vector", new DataType.Vector(4), false));

        List<String> rows = List.of(
            "{\"id\": 1, \"vector\": [1.0, 1.0, 1.0, 1.0]}",
            "{\"id\": 2, \"vector\": [2.0, 2.0, 2.0, 2.0]}");

        try (Connection connection = await(Lancedb.connect("/tmp/my-lancedb"))) {
            try (Table table = await(connection.createTable("items", schema, rows))) {
                System.out.println("rows: " + await(table.countRows()));

                List<String> nearest = await(table.vectorSearch(new float[] {1.0f, 1.0f, 1.0f, 1.0f}));
                System.out.println(nearest);
            }
        }
    }
}
```

## Try It: `example` module

`bindings/java/example` is a minimal runnable app (`application` plugin) that opens a local LanceDB
database under `example/lancedb-data`, creates a table, and inserts a few rows — see
`example/src/main/java/com/lancedb/example/Main.java`. Run it with:

```bash
./bindings/java/gradlew -p bindings/java :example:run
```

This has been run end-to-end in the environment this was drafted in (JDK 25 via SDKMAN); expect output like:

```text
Opening local LanceDB at .../bindings/java/example/lancedb-data
Inserted 3 rows into table 'items'
All rows:
  {"id":1,"title":"first item","vector":[0.1,0.2,0.3,0.4]}
  ...
Nearest to [0.1, 0.2, 0.3, 0.4]:
  {"id":1,"title":"first item","vector":[0.1,0.2,0.3,0.4],"_distance":0.0}
  ...
```

## Build Prerequisites

You only need these if you are regenerating bindings or building from source in this repository:

- **JDK 22 or newer.** The generator (`uniffi-bindgen-java` 0.4.1) emits code against
  `java.lang.foreign.SymbolLookup` (the Panama FFM API), which is only stable (non-preview) starting with
  JDK 22. [SDKMAN](https://sdkman.io) is the easiest way to install one alongside other JDKs:
  ```bash
  sdk install java 25.0.2-open
  ```
- Rust toolchain for this repository, plus `protoc` (see `../uniffi/README.md`)
- `uniffi-bindgen-java` 0.4.1, matched to the `uniffi` version in `../uniffi/Cargo.toml` (currently `0.31`;
  the two must agree on UniFFI's scaffolding contract version or you'll get
  `UniFFI contract version mismatch` at class-init time)

Install the generator with:

```bash
cargo install uniffi-bindgen-java --git https://github.com/IronCoreLabs/uniffi-bindgen-java.git --tag 0.4.1
```

## Regenerate

From the repository root:

```bash
./bindings/java/gradlew -p bindings/java :lancedb-uniffi:generateJavaBindings
```

The generated Java sources are written to `bindings/java/lancedb-uniffi/build/generated/sources/uniffi/java`
and are not committed to the repository.

The checked-in Gradle default version is `0.1.0-SNAPSHOT`. Release and publish flows can override it with
`-Plancedb.version=<version>`.

## Build And Test

From the repository root:

```bash
./bindings/java/gradlew -p bindings/java :lancedb-uniffi:check
```

`check` generates Java bindings on demand before compiling and testing.

Local builds stage the host `lancedb_uniffi` native library as a classpath resource. Tests also add the
host native output directory to `java.library.path`.

## Release Packaging

Release builds publish one `lancedb-uniffi` jar that contains native libraries for:

- `linux-x86-64`
- `linux-aarch64`
- `darwin-x86-64`
- `darwin-aarch64`
- `win32-x86-64`
- `win32-aarch64`

When prebuilt natives are supplied, `-Plancedb.native.prebuiltDir` must point at a directory laid out like:

```text
<dir>/linux-x86-64/liblancedb_uniffi.so
<dir>/linux-aarch64/liblancedb_uniffi.so
<dir>/darwin-x86-64/liblancedb_uniffi.dylib
<dir>/darwin-aarch64/liblancedb_uniffi.dylib
<dir>/win32-x86-64/lancedb_uniffi.dll
<dir>/win32-aarch64/lancedb_uniffi.dll
```

Pass `-Plancedb.native.rids=<comma-separated prefixes>` to restrict packaging to a subset of the six
platforms above — e.g. a CI matrix that only cross-builds for `linux-x86-64,darwin-aarch64,win32-x86-64`
should pass that same list here, otherwise `prepareNativeLibraries` fails looking for the platforms it
never built. This must include the RID of whatever machine runs the Gradle build itself (host-platform
detection still runs unconditionally).
