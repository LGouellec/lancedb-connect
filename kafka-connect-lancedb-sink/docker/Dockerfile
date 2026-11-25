# syntax=docker/dockerfile:1.7
# Kafka Connect worker image with the LanceDB sink connector installed.
#
# Build context is the repository root (the connector depends on ../bindings/java and
# ../bindings/uniffi through a Gradle composite build), e.g. from the repo root:
#   docker build -f kafka-connect-lancedb-sink/docker/Dockerfile -t lancedb-connect .
# docker-compose.yml next to this file does exactly that.
#
# Why not an off-the-shelf Connect image: lancedb-uniffi's generated Java code uses the Panama FFM
# API, so the worker needs JDK 22+ (the apache/kafka and Confluent images ship JDK 17/21), and the
# native library must be built for Linux -- a plugin bundle built on a macOS host only contains a
# .dylib.

# Must match the broker image in docker-compose.yml.
ARG KAFKA_VERSION=4.1.0

# The Kafka distribution (bin/, libs/, config/) is taken from the official image, which the
# compose stack already pulls for the broker, rather than downloaded from archive.apache.org
# (throttled to a few hundred KB/s; dlcdn.apache.org only carries the latest releases).
FROM apache/kafka:${KAFKA_VERSION} AS kafka-dist

# ---------------------------------------------------------------------------------------------
# Build: the lancedb-uniffi native library (release), then the connector's plugin.path bundle.
# ---------------------------------------------------------------------------------------------
FROM rust:1-bookworm AS builder

# libprotobuf-dev provides the well-known types (google/protobuf/empty.proto, ...) that lance's
# protos import; Debian's protobuf-compiler package ships protoc without them.
RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*

# JDK 25 for Gradle and uniffi-bindgen-java's output (JDK 22+ required; Gradle 9.3 can't run on 27).
COPY --from=eclipse-temurin:25-jdk /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH

# Must match the uniffi version in bindings/uniffi/Cargo.toml (see bindings/java/README.md).
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo install uniffi-bindgen-java \
        --git https://github.com/IronCoreLabs/uniffi-bindgen-java.git --tag 0.4.1 --locked

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY bindings/uniffi bindings/uniffi
COPY bindings/java bindings/java
COPY kafka-connect-lancedb-sink kafka-connect-lancedb-sink

# Lower this (e.g. --build-arg CARGO_BUILD_JOBS=2) if the build runs out of memory: the lancedb
# dependency tree is large and a release build can use several GB per parallel rustc job.
ARG CARGO_BUILD_JOBS=4
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS} \
    CARGO_PROFILE_RELEASE_DEBUG=false

# The cache mount on target/ keeps incremental rebuilds fast but isn't part of the image, so the
# library is copied out, into the <jna-prefix>/<file> layout lancedb.native.prebuiltDir expects,
# within the same step.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release -p lancedb-uniffi \
    && case "$(uname -m)" in \
         x86_64) prefix=linux-x86-64 ;; \
         aarch64) prefix=linux-aarch64 ;; \
         *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;; \
       esac \
    && mkdir -p /prebuilt/$prefix \
    && cp target/release/liblancedb_uniffi.so /prebuilt/$prefix/ \
    && echo $prefix > /prebuilt/PREFIX

# Release version stamped on the jars (e.g. 0.2.0); empty keeps gradle.properties' SNAPSHOT version.
ARG VERSION=

# prebuiltDir makes the included ../bindings/java build use the library above instead of running
# its own (debug, host) `cargo build`.
RUN --mount=type=cache,target=/root/.gradle \
    cd kafka-connect-lancedb-sink \
    && ./gradlew --no-daemon --console=plain assemble \
        -Plancedb.native.prebuiltDir=/prebuilt \
        -Plancedb.native.rids=$(cat /prebuilt/PREFIX) \
        ${VERSION:+-Pversion=$VERSION}

# ---------------------------------------------------------------------------------------------
# Plugin export (not part of the image): the plugin.path directory plus the Linux native library,
# for release archives. CI extracts it with
#   docker buildx build --target plugin-dist --output type=local,dest=<dir> ...
# The generated binding loads the native library from java.library.path or from the absolute
# path in -Duniffi.component.lancedb.libraryOverride, not from inside the jar, so it ships
# alongside the jars.
# ---------------------------------------------------------------------------------------------
FROM scratch AS plugin-dist
COPY --from=builder /src/kafka-connect-lancedb-sink/build/plugin/kafka-connect-lancedb-sink /kafka-connect-lancedb-sink/
COPY --from=builder /prebuilt/linux-*/liblancedb_uniffi.so /kafka-connect-lancedb-sink/native/

# ---------------------------------------------------------------------------------------------
# Runtime: a Kafka Connect distributed worker on JDK 25. Must stay the last stage: it is the
# default target, which docker-compose.yml and the CI image build use.
# ---------------------------------------------------------------------------------------------
FROM eclipse-temurin:25-jre

# curl is used by the compose healthcheck.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=kafka-dist /opt/kafka /opt/kafka

COPY --from=builder /src/kafka-connect-lancedb-sink/build/plugin/kafka-connect-lancedb-sink \
    /opt/kafka/plugins/kafka-connect-lancedb-sink
COPY --from=builder /prebuilt/linux-*/liblancedb_uniffi.so /opt/lancedb/native/liblancedb_uniffi.so
COPY kafka-connect-lancedb-sink/docker/connect-distributed.properties /opt/kafka/config/connect-lancedb.properties

# - libraryOverride: the generated binding loads the native library from this absolute path
#   (see NamespaceLibrary.findLibraryName) instead of searching java.library.path.
# - enable-native-access: allows the FFM downcalls without a warning (a hard error in later JDKs).
ENV KAFKA_OPTS="--enable-native-access=ALL-UNNAMED -Duniffi.component.lancedb.libraryOverride=/opt/lancedb/native/liblancedb_uniffi.so" \
    KAFKA_HEAP_OPTS="-Xms512m -Xmx1g" \
    PATH=/opt/kafka/bin:$PATH

# LanceDB tables written by the sample connector configs (lancedb.uri=/data/lancedb).
RUN mkdir -p /data/lancedb
VOLUME /data/lancedb

EXPOSE 8083
CMD ["connect-distributed.sh", "/opt/kafka/config/connect-lancedb.properties"]
