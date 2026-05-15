#!/usr/bin/env bash
# Build the duckdb-delta extension from the in-repo submodule + patches,
# then copy the produced binary into core/src/main/resources/extensions/
# so DuckDBRuntime.loadBundledExtensions can pick it up at runtime.
#
# This is the "local build" path documented in the Phase 2 plan:
#   - extensions/duckdb-delta/  is the git submodule (upstream source).
#   - patches/duckdb-delta/     holds local patches (none in Phase 2).
#   - core/src/main/resources/extensions/<platform>/ is where the JAR
#     bundles per-platform binaries.
#
# Idempotent: re-running with no submodule SHA change is a no-op.
#
# Tool requirements on the build host: cmake, cargo (rustup-installed
# stable toolchain), make, a C++ compiler, and curl. Vcpkg is bootstrapped
# inside the submodule build on first run.
#
# First-time build takes ~15–30 min (Rust + delta-kernel-rs FFI + DuckDB
# bundled submodule build). Subsequent runs reuse cmake/cargo caches and
# are much faster.
#
# Override with FORCE=1 to rebuild even when the marker says the current
# submodule SHA is already built.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

SUBMODULE_DIR="$REPO_ROOT/extensions/duckdb-delta"
PATCHES_DIR="$REPO_ROOT/patches/duckdb-delta"
EXTENSIONS_RESOURCES="$REPO_ROOT/core/src/main/resources/extensions"

# The extension registers itself with DuckDB as `delta` (see
# extensions/duckdb-delta/extension_config.cmake → `duckdb_extension_load(delta …)`).
# Make's default release output therefore lands at:
#   build/release/extension/delta/delta.duckdb_extension
# Inside our JAR we rename to duckdb_delta.duckdb_extension to avoid
# colliding with any community `delta` extension a user might also load.
EXT_INTERNAL_NAME="delta"
EXT_BUNDLE_NAME="duckdb_delta"

# Detect platform → match DuckDBRuntime.loadExtensionResource's directory
# layout: linux_amd64, linux_arm64, osx_amd64, osx_arm64.
case "$(uname -s)" in
    Linux)  PLATFORM_OS="linux" ;;
    Darwin) PLATFORM_OS="osx" ;;
    *) echo "error: unsupported OS: $(uname -s)" >&2; exit 1 ;;
esac
case "$(uname -m)" in
    x86_64|amd64) PLATFORM_ARCH="amd64" ;;
    arm64|aarch64) PLATFORM_ARCH="arm64" ;;
    *) echo "error: unsupported arch: $(uname -m)" >&2; exit 1 ;;
esac
PLATFORM="${PLATFORM_OS}_${PLATFORM_ARCH}"

DEST_DIR="$EXTENSIONS_RESOURCES/$PLATFORM"
DEST_FILE="$DEST_DIR/${EXT_BUNDLE_NAME}.duckdb_extension"
# Marker file records the SUBMODULE_SHA + PATCHES_FINGERPRINT after a
# successful build so a no-op re-run is fast. Hidden so it doesn't show
# up in `ls extensions/<platform>/`.
MARKER_FILE="$DEST_DIR/.${EXT_BUNDLE_NAME}.build-marker"

if [ ! -d "$SUBMODULE_DIR/.git" ] && [ ! -f "$SUBMODULE_DIR/.git" ]; then
    echo "error: submodule not initialized at $SUBMODULE_DIR" >&2
    echo "       run: git submodule update --init --recursive $SUBMODULE_DIR" >&2
    exit 1
fi

# Compute current build fingerprint = submodule SHA + sha256 of patches dir.
SUBMODULE_SHA="$(git -C "$SUBMODULE_DIR" rev-parse HEAD)"
if compgen -G "$PATCHES_DIR/*.patch" > /dev/null; then
    PATCHES_FP="$(cat "$PATCHES_DIR"/*.patch | shasum -a 256 | awk '{print $1}')"
else
    PATCHES_FP="no-patches"
fi
CURRENT_FP="${SUBMODULE_SHA}:${PATCHES_FP}"

# Skip the build if a prior run produced a binary for this exact fingerprint.
if [ "${FORCE:-}" != "1" ] && [ -f "$DEST_FILE" ] && [ -f "$MARKER_FILE" ]; then
    PREV_FP="$(cat "$MARKER_FILE")"
    if [ "$PREV_FP" = "$CURRENT_FP" ]; then
        echo "duckdb-delta already built for ${PLATFORM} at SHA ${SUBMODULE_SHA:0:7} — skipping."
        echo "  (set FORCE=1 to rebuild anyway)"
        exit 0
    fi
fi

for tool in cmake cargo make curl; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "error: required tool '$tool' not found in PATH" >&2
        exit 1
    fi
done

# The duckdb-delta repo has its own submodules (duckdb itself,
# extension-ci-tools, delta-kernel-rs via cargo). Init recursively so the
# Makefile finds everything it expects.
echo "Initializing nested submodules under $SUBMODULE_DIR …"
git -C "$REPO_ROOT" submodule update --init --recursive "$SUBMODULE_DIR"

# Reset submodule working tree before applying patches. This wipes any
# previously applied patches and any local experimental edits inside the
# submodule — patches/ is the canonical home for changes, NOT the
# submodule working tree.
echo "Resetting submodule working tree to clean state …"
git -C "$SUBMODULE_DIR" reset --hard HEAD --quiet
git -C "$SUBMODULE_DIR" clean -fdx --quiet -- ':!build' ':!duckdb_unittest_tempdir'

if compgen -G "$PATCHES_DIR/*.patch" > /dev/null; then
    echo "Applying $(ls "$PATCHES_DIR"/*.patch | wc -l | tr -d ' ') patch(es) from $PATCHES_DIR …"
    for p in "$PATCHES_DIR"/*.patch; do
        echo "  applying $(basename "$p")"
        git -C "$SUBMODULE_DIR" apply --whitespace=nowarn "$p"
    done
else
    echo "No patches in $PATCHES_DIR — building unmodified upstream."
fi

echo "Building duckdb-delta for ${PLATFORM} (first build is ~15–30 min) …"
(cd "$SUBMODULE_DIR" && make release)

BUILT_BIN="$SUBMODULE_DIR/build/release/extension/${EXT_INTERNAL_NAME}/${EXT_INTERNAL_NAME}.duckdb_extension"
if [ ! -f "$BUILT_BIN" ]; then
    echo "error: expected output not found at $BUILT_BIN" >&2
    echo "       check $SUBMODULE_DIR/build/release for actual output paths" >&2
    exit 2
fi

mkdir -p "$DEST_DIR"
cp "$BUILT_BIN" "$DEST_FILE"
echo "$CURRENT_FP" > "$MARKER_FILE"

echo
echo "✓ duckdb-delta built and bundled:"
echo "    submodule SHA  : ${SUBMODULE_SHA}"
echo "    patches        : ${PATCHES_FP}"
echo "    platform       : ${PLATFORM}"
echo "    source         : ${BUILT_BIN}"
echo "    bundled at     : ${DEST_FILE}"
