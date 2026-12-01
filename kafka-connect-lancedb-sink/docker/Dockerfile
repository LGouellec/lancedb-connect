# syntax=docker/dockerfile:1.7
# Kafka Connect worker image with the LanceDB sink connector installed.
#
# Build context is the repository root (the connector depends on ../bindings/java and
# ../bindings/uniffi through a Gradle composite build), e.g. from the repo root:
#   docker build -f kafka-connect-lancedb-sink/docker/Dockerfile -t lancedb-connect .
# docker-compose.yml next to this file does exactly that.
#
# The runtime is Confluent's cp-kafka-connect-base image, with two additions: a JDK 25, since
# lancedb-uniffi's generated Java code uses the Panama FFM API (JDK 22+) and the image ships
# JDK 21; and the native library built for Linux here -- a plugin bundle built on a macOS host
# only contains a .dylib.

# Confluent Platform 8.3 ships Kafka 4.3, matching the broker image in docker-compose.yml.
ARG CP_VERSION=8.3.3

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
# Runtime: Confluent's Kafka Connect image (Community License, no connectors preinstalled), with
# a JDK 25 added for lancedb-uniffi. Must stay the last stage: it is the default target, which
# docker-compose.yml and the CI image build use.
#
# Configure the worker the usual Confluent way, with CONNECT_* environment variables
# (CONNECT_BOOTSTRAP_SERVERS -> bootstrap.servers, ...). The image requires
# CONNECT_BOOTSTRAP_SERVERS, CONNECT_GROUP_ID, CONNECT_{CONFIG,OFFSET,STATUS}_STORAGE_TOPIC,
# CONNECT_KEY_CONVERTER, CONNECT_VALUE_CONVERTER and CONNECT_REST_ADVERTISED_HOST_NAME; see
# docker-compose.yml.
# ---------------------------------------------------------------------------------------------
FROM confluentinc/cp-kafka-connect-base:${CP_VERSION}

# The base image's JDK 21 can't run lancedb-uniffi's Panama FFM code; kafka-run-class uses
# JAVA_HOME when set, so the worker runs on this JDK 25 instead. (glibc check: the native library
# needs GLIBC_2.34 at most, which the image's UBI 9 base provides.)
COPY --from=eclipse-temurin:25-jre /opt/java/openjdk /opt/java/openjdk-25

# In the image's default plugin.path (CONNECT_PLUGIN_PATH).
COPY --from=builder /src/kafka-connect-lancedb-sink/build/plugin/kafka-connect-lancedb-sink \
    /usr/share/confluent-hub-components/kafka-connect-lancedb-sink
COPY --from=builder /prebuilt/linux-*/liblancedb_uniffi.so /opt/lancedb/native/liblancedb_uniffi.so

# LanceDB tables written by the sample connector configs (lancedb.uri=/data/lancedb); the
# worker runs as the base image's non-root appuser.
USER root
RUN mkdir -p /data/lancedb && chown appuser:appuser /data/lancedb
USER appuser
VOLUME /data/lancedb

# - libraryOverride: the generated binding loads the native library from this absolute path
#   (see NamespaceLibrary.findLibraryName) instead of searching java.library.path.
# - enable-native-access: allows the FFM downcalls without a warning (a hard error in later JDKs).
# - The env config provider lets connector configs reference worker environment variables, e.g.
#   "lancedb.embedding.openai.api.key": "${env:OPENAI_API_KEY}".
ENV JAVA_HOME=/opt/java/openjdk-25 \
    PATH=/opt/java/openjdk-25/bin:$PATH \
    KAFKA_OPTS="--enable-native-access=ALL-UNNAMED -Duniffi.component.lancedb.libraryOverride=/opt/lancedb/native/liblancedb_uniffi.so" \
    KAFKA_HEAP_OPTS="-Xms512m -Xmx1g" \
    CONNECT_CONFIG_PROVIDERS=env \
    CONNECT_CONFIG_PROVIDERS_ENV_CLASS=org.apache.kafka.common.config.provider.EnvVarConfigProvider
