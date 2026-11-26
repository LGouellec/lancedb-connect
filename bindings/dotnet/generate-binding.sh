#!/bin/bash

# Builds the lancedb-uniffi native library and regenerates the C# bindings from it,
# mirroring https://github.com/dotstream/slatedb-csharp-binding's generate-binding.sh.
#
# Unlike that project, this one doesn't need a vendor+patch step: the Rust UniFFI crate
# (../uniffi) already lives in this repo, so there's nothing to fetch from a remote
# release tarball.

set -e

all="${1:-false}"
generate_bindings="${2:-true}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
UNIFFI_CRATE_DIR="$REPO_ROOT/bindings/uniffi"
DOTNET_DIR="$REPO_ROOT/bindings/dotnet"
RUNTIMES_DIR="$DOTNET_DIR/src/LanceDb/runtimes"

RIDS=(
    osx-arm64  osx-x64
    linux-arm64 linux-x64
    win-arm64 win-x64
)

RUST_TARGETS=(
    aarch64-apple-darwin x86_64-apple-darwin
    aarch64-unknown-linux-gnu x86_64-unknown-linux-gnu
    aarch64-pc-windows-msvc x86_64-pc-windows-msvc
)

LIB_NAMES=(
    liblancedb_uniffi.dylib liblancedb_uniffi.dylib
    liblancedb_uniffi.so liblancedb_uniffi.so
    lancedb_uniffi.dll lancedb_uniffi.dll
)

echo "Using: $(cargo --version), $(rustc --version)"

echo "Running on uname -s=$(uname -s), uname -m=$(uname -m)"

# -----------------------------
#  PLATFORM DETECTION (ROBUST)
# -----------------------------
OS="$(uname -s)"

is_windows=false
is_macos=false
is_linux=false

case "$OS" in
    MINGW*|MSYS*|CYGWIN*) is_windows=true ;;
    Darwin)               is_macos=true ;;
    Linux)                is_linux=true ;;
esac

detect_native_rid() {
    local arch
    case "$(uname -m)" in
        arm64|aarch64) arch="arm64" ;;
        *)             arch="x64" ;;
    esac

    if $is_macos; then
        echo "osx-$arch"
    elif $is_linux; then
        echo "linux-$arch"
    elif $is_windows; then
        echo "win-$arch"
    else
        echo "linux-$arch"
    fi
}

NATIVE_RID="$(detect_native_rid)"

HAS_ZIGBUILD=false
if command -v cargo-zigbuild &>/dev/null || [ -f "$HOME/.cargo/bin/cargo-zigbuild" ]; then
    HAS_ZIGBUILD=true
fi

if [ "$all" = true ] && [ "$HAS_ZIGBUILD" = false ]; then
    echo "Error: all requires cargo-zigbuild. Install: brew install zig && cargo install cargo-zigbuild" >&2
    exit 1
fi

if [ "$generate_bindings" = true ] && ! command -v uniffi-bindgen-cs &>/dev/null; then
    cargo install uniffi-bindgen-cs --git https://github.com/NordSecurity/uniffi-bindgen-cs --tag v0.11.0+v0.31.0
fi

# uniffi-bindgen-cs shells out to csharpier to format the generated bindings
export PATH="$PATH:$HOME/.dotnet/tools"
if [ "$generate_bindings" = true ] && ! command -v csharpier &>/dev/null; then
    dotnet tool install -g csharpier --version 1.3.0
fi

# Global tools find the .NET runtime through DOTNET_ROOT. Package-manager installs (e.g. Homebrew)
# don't live in the default location, so derive it from the runtime dotnet itself reports.
if [ -z "${DOTNET_ROOT:-}" ]; then
    runtime_dir="$(dotnet --list-runtimes | awk '/^Microsoft.NETCore.App /{print $3}' | tail -1 | tr -d '[]')"
    [ -n "$runtime_dir" ] && export DOTNET_ROOT="$(dirname "$(dirname "$runtime_dir")")"
fi

# uniffi-bindgen-cs ignores a csharpier failure and writes unformatted code, which then fails
# CI's "generated bindings are up to date" check (CI formats with csharpier 1.3.0). Fail early instead.
if [ "$generate_bindings" = true ] && ! csharpier --version &>/dev/null; then
    echo "Error: csharpier can't run (try setting DOTNET_ROOT):" >&2
    csharpier --version >&2 || true
    exit 1
fi

mkdir -p "$RUNTIMES_DIR"

SUCCEEDED=""
FAILED=""

for i in "${!RIDS[@]}"; do
    RID="${RIDS[$i]}"
    TARGET="${RUST_TARGETS[$i]}"
    LIB_NAME="${LIB_NAMES[$i]}"
    OUT_DIR="$RUNTIMES_DIR/$RID/native"

    if [ "$all" = false ] && [ "$RID" != "$NATIVE_RID" ]; then
        continue
    fi

    if [[ "$RID" == osx-* ]] && ! $is_macos; then
        echo "  Skipping $RID (requires macOS host)"
        continue
    fi

    if [[ "$RID" == linux-* ]] && ! $is_linux; then
        echo "  Skipping $RID (requires Linux host)"
        continue
    fi

    if [[ "$RID" == win-* ]] && ! $is_windows; then
        echo "  Skipping $RID (requires Windows host)"
        continue
    fi

    echo ""
    echo "=== Building $RID ($TARGET) ==="

    rustup target add "$TARGET" 2>/dev/null || true
    mkdir -p "$OUT_DIR"

    if $is_linux && [ "$RID" != "$NATIVE_RID" ]; then
        BUILD_CMD=(cargo zigbuild)
    else
        BUILD_CMD=(cargo build)
    fi

    if "${BUILD_CMD[@]}" --release -p lancedb-uniffi --target "$TARGET" \
        --manifest-path "$REPO_ROOT/Cargo.toml" 2>&1; then

        SRC="$REPO_ROOT/target/$TARGET/release/$LIB_NAME"

        if [ "$generate_bindings" = true ]; then
            uniffi-bindgen-cs --library "$SRC" --out-dir "$DOTNET_DIR" --config "$UNIFFI_CRATE_DIR/uniffi.toml"
            mv "$DOTNET_DIR/lancedb.cs" "$DOTNET_DIR/src/LanceDb/Interop/UniffiLancedb.g.cs"
        fi

        if [ -f "$SRC" ]; then
            cp "$SRC" "$OUT_DIR/$LIB_NAME"

            case "$LIB_NAME" in
                *.dylib) strip -x "$OUT_DIR/$LIB_NAME" 2>/dev/null || true ;;
                *.so)    strip --strip-debug "$OUT_DIR/$LIB_NAME" 2>/dev/null || true ;;
                *.dll)   strip --strip-debug "$OUT_DIR/$LIB_NAME" 2>/dev/null || true ;;
            esac

            SIZE=$(du -h "$OUT_DIR/$LIB_NAME" | cut -f1)
            echo "  -> $OUT_DIR/$LIB_NAME ($SIZE)"
            SUCCEEDED="$SUCCEEDED $RID"
        else
            echo "  Error: built successfully but $SRC not found" >&2
            FAILED="$FAILED $RID"
        fi
    else
        echo "  Build failed for $RID" >&2
        FAILED="$FAILED $RID"
    fi
done

echo ""
echo "=== Summary ==="
echo "Succeeded:${SUCCEEDED:- none}"
echo "Failed:   ${FAILED:- none}"
echo ""
echo "Native libraries are in: $RUNTIMES_DIR/"

cd "$DOTNET_DIR"
dotnet build
