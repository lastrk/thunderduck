"""
Differential tests for Spark spark.read.format("delta").load(...).

Fixtures are written in-process with deltalake (delta-rs Python bindings) so
they don't depend on the reference Spark server having Delta Lake working
yet — only reads go through both Spark Connect servers. Both servers must
have Delta support (delta-spark on reference, the duckdb delta extension
on thunderduck) for the reads themselves to succeed.

Covers:
- simple read parity
- partitioned read
- time travel by version (versionAsOf option)
- time travel by timestamp (timestampAsOf option)
- schema with nested structs
"""

import os
import sys
import time
from pathlib import Path

import pyarrow as pa
import pytest


sys.path.insert(0, str(Path(__file__).parent.parent))

from utils.dataframe_diff import assert_dataframes_equal  # noqa: E402


try:
    from deltalake import DeltaTable, write_deltalake
except ImportError as exc:  # pragma: no cover
    pytest.skip(f"deltalake not installed: {exc}", allow_module_level=True)


# Skip every test in this module unless the bundled duckdb_delta extension
# is reliably present. The relaxed-mode CI build does not pass
# -Pbuild-extension, so core/src/main/resources/extensions/<platform>/
# delta.duckdb_extension is absent and `delta_scan` / `ATTACH ... (TYPE DELTA)`
# fail at runtime with a Catalog Error. Strict mode bundles the binary.
_COMPAT_MODE = os.environ.get("THUNDERDUCK_COMPAT_MODE", "auto").lower()
if _COMPAT_MODE != "strict":
    pytest.skip(
        "Delta read tests require the bundled duckdb_delta extension; "
        "set THUNDERDUCK_COMPAT_MODE=strict (built with -Pbuild-extension).",
        allow_module_level=True,
    )




# ----- fixtures --------------------------------------------------------------


@pytest.fixture(scope="module")
def simple_delta_path(tmp_path_factory):
    """A flat delta table with primitive columns."""
    path = tmp_path_factory.mktemp("delta_simple") / "tbl"
    table = pa.table({
        "id": pa.array([1, 2, 3, 4, 5], type=pa.int32()),
        "name": pa.array(["alice", "bob", "carol", "dave", None], type=pa.string()),
        "score": pa.array([10.0, 20.5, 30.25, None, 50.0], type=pa.float64()),
    })
    write_deltalake(str(path), table)
    return str(path)


@pytest.fixture(scope="module")
def partitioned_delta_path(tmp_path_factory):
    """A delta table partitioned by `country`."""
    path = tmp_path_factory.mktemp("delta_partitioned") / "tbl"
    table = pa.table({
        "id": pa.array([1, 2, 3, 4, 5, 6], type=pa.int32()),
        "country": pa.array(["br", "br", "us", "us", "co", "mx"], type=pa.string()),
        "amount": pa.array([100, 200, 300, 400, 500, 600], type=pa.int64()),
    })
    write_deltalake(str(path), table, partition_by=["country"])
    return str(path)


@pytest.fixture(scope="module")
def versioned_delta(tmp_path_factory):
    """A delta table with three commits — used for time-travel tests.

    Returns the path plus the version-to-timestamp mapping captured from
    DeltaTable.history(), so tests can reference each commit by either form.
    """
    path = tmp_path_factory.mktemp("delta_versioned") / "tbl"

    # v0: 2 rows
    write_deltalake(str(path), pa.table({
        "id": pa.array([1, 2], type=pa.int32()),
        "label": pa.array(["a", "b"], type=pa.string()),
    }))
    time.sleep(1.1)  # ensure distinct second-level timestamps between commits

    # v1: append 2 more rows
    write_deltalake(str(path), pa.table({
        "id": pa.array([3, 4], type=pa.int32()),
        "label": pa.array(["c", "d"], type=pa.string()),
    }), mode="append")
    time.sleep(1.1)

    # v2: append 2 more rows
    write_deltalake(str(path), pa.table({
        "id": pa.array([5, 6], type=pa.int32()),
        "label": pa.array(["e", "f"], type=pa.string()),
    }), mode="append")

    history = DeltaTable(str(path)).history()
    # delta-rs returns history newest-first; flip and pick (version, timestamp_ms).
    # Timestamps come back as ms since epoch.
    ordered = sorted(history, key=lambda h: h["version"])
    version_timestamps = {h["version"]: h["timestamp"] for h in ordered}

    return {
        "path": str(path),
        "version_timestamps_ms": version_timestamps,
    }


@pytest.fixture(scope="module")
def struct_delta_path(tmp_path_factory):
    """A delta table with a nested struct column."""
    path = tmp_path_factory.mktemp("delta_struct") / "tbl"
    addr_type = pa.struct([
        pa.field("street", pa.string()),
        pa.field("zip", pa.string()),
    ])
    table = pa.table({
        "id": pa.array([1, 2, 3], type=pa.int32()),
        "addr": pa.array(
            [
                {"street": "1 main st", "zip": "01234"},
                {"street": "2 oak ln", "zip": "56789"},
                {"street": None, "zip": None},
            ],
            type=addr_type,
        ),
    })
    write_deltalake(str(path), table)
    return str(path)


# ----- tests -----------------------------------------------------------------


def _ms_to_iso(ts_ms: int) -> str:
    """Convert ms-since-epoch to an ISO-8601 UTC string Delta accepts.

    Includes millisecond precision so the resulting timestamp isn't earlier
    than the original commit time after rounding. Whole-second truncation
    triggers DELTA_TIMESTAMP_EARLIER_THAN_AVAILABLE on the reference side.
    """
    import datetime
    dt = datetime.datetime.fromtimestamp(ts_ms / 1000.0, tz=datetime.UTC)
    # isoformat with timespec='milliseconds' yields '...T17:30:07.878+00:00';
    # swap the offset for 'Z' to match Spark's preferred form.
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


@pytest.mark.differential
class TestDeltaRead_Differential:
    """Read-side parity between reference Spark (delta-spark) and thunderduck
    (DuckDB delta extension via spark.read.format('delta'))."""

    @pytest.mark.timeout(60)
    def test_simple_read(self, simple_delta_path, spark_reference, spark_thunderduck):
        """Flat schema with primitives + NULLs."""
        def run(spark):
            return spark.read.format("delta").load(simple_delta_path).orderBy("id")
        assert_dataframes_equal(
            run(spark_reference), run(spark_thunderduck), "delta_simple",
            ignore_nullable=True,
        )

    @pytest.mark.timeout(60)
    def test_partitioned_read(self, partitioned_delta_path, spark_reference, spark_thunderduck):
        """Partitioned table — all partitions returned in one scan."""
        def run(spark):
            return spark.read.format("delta").load(partitioned_delta_path).orderBy("id")
        assert_dataframes_equal(
            run(spark_reference), run(spark_thunderduck), "delta_partitioned",
            ignore_nullable=True,
        )

    @pytest.mark.timeout(60)
    def test_time_travel_by_version(self, versioned_delta, spark_reference, spark_thunderduck):
        """versionAsOf=0 returns only the first 2 rows; versionAsOf=2 returns all 6."""
        path = versioned_delta["path"]
        for v in (0, 1, 2):
            def run(spark, v=v):
                return spark.read.format("delta").option("versionAsOf", v).load(path).orderBy("id")
            assert_dataframes_equal(
                run(spark_reference), run(spark_thunderduck),
                f"delta_versionAsOf={v}", ignore_nullable=True,
            )

    @pytest.mark.timeout(60)
    @pytest.mark.skip(reason=(
        "Bundled duckdb_delta snapshot (lastrk/duckdb-delta@c58868e) accepts "
        "ATTACH ... (TYPE DELTA, TIMESTAMP '...') syntactically but silently "
        "drops the TIMESTAMP option — SELECT returns the latest snapshot. "
        "RelationConverter now throws PlanConversionException for timestampAsOf "
        "rather than return wrong results; re-enable this test when a newer "
        "snapshot wires TIMESTAMP through delta-kernel-rs."
    ))
    def test_time_travel_by_timestamp(self, versioned_delta, spark_reference, spark_thunderduck):
        """timestampAsOf for each commit returns the same rows as versionAsOf for that version."""
        path = versioned_delta["path"]
        for v, ts_ms in versioned_delta["version_timestamps_ms"].items():
            ts_iso = _ms_to_iso(ts_ms)
            def run(spark, ts_iso=ts_iso):
                return spark.read.format("delta").option("timestampAsOf", ts_iso).load(path).orderBy("id")
            assert_dataframes_equal(
                run(spark_reference), run(spark_thunderduck),
                f"delta_timestampAsOf=v{v}", ignore_nullable=True,
            )

    @pytest.mark.timeout(60)
    def test_struct_column(self, struct_delta_path, spark_reference, spark_thunderduck):
        """Nested struct column round-trips."""
        def run(spark):
            return spark.read.format("delta").load(struct_delta_path).orderBy("id")
        assert_dataframes_equal(
            run(spark_reference), run(spark_thunderduck), "delta_struct",
            ignore_nullable=True,
        )
