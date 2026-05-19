"""
Differential tests for Delta Lake write operations (append + CTAS).

Tests write via the thunderduck server and read back via both servers.
Covers REQ-DELTA-W01 (append), REQ-DELTA-W02 (CTAS), REQ-DELTA-W05
(partitioned CTAS). Blocked features (overwrite, ignore) are present as
skipped stubs with documented unblock conditions.
"""

import os
import sys
from pathlib import Path

import pyarrow as pa
import pytest


sys.path.insert(0, str(Path(__file__).parent.parent))

from utils.dataframe_diff import assert_dataframes_equal  # noqa: E402


try:
    from deltalake import write_deltalake
except ImportError as exc:  # pragma: no cover
    pytest.skip(f"deltalake not installed: {exc}", allow_module_level=True)


# Skip every test in this module unless the bundled duckdb_delta extension
# is reliably present. The relaxed-mode CI build does not pass
# -Pbuild-extension, so core/src/main/resources/extensions/<platform>/
# delta.duckdb_extension is absent and write-path ATTACH ... (TYPE DELTA)
# / delta_scan calls fail at runtime with a Catalog Error.
_COMPAT_MODE = os.environ.get("THUNDERDUCK_COMPAT_MODE", "auto").lower()
if _COMPAT_MODE != "strict":
    pytest.skip(
        "Delta write tests require the bundled duckdb_delta extension; "
        "set THUNDERDUCK_COMPAT_MODE=strict (built with -Pbuild-extension).",
        allow_module_level=True,
    )


# ----- fixtures --------------------------------------------------------------


@pytest.fixture(scope="module")
def source_data():
    """Fixed PyArrow table used across write tests.  Immutable — safe to share at module scope."""
    return pa.table({
        "id":     pa.array([1, 2, 3, 4, 5], type=pa.int32()),
        "name":   pa.array(["alice", "bob", "carol", "dave", "eve"], type=pa.string()),
        "score":  pa.array([10.0, 20.5, 30.25, 40.0, 50.75], type=pa.float64()),
        "region": pa.array(["us", "us", "eu", "eu", "apac"], type=pa.string()),
        "year":   pa.array([2023, 2024, 2023, 2024, 2023], type=pa.int32()),
    })


# ----- tests -----------------------------------------------------------------


@pytest.mark.differential
class TestDeltaWrite_Differential:
    """Write via thunderduck, read back via both servers, assert parity."""

    @pytest.mark.timeout(120)
    def test_ctas_write_and_read(
        self, source_data, tmp_path, spark_thunderduck, spark_reference
    ):
        """CTAS write 5 rows via thunderduck, read back via both servers."""
        path = str(tmp_path / "tbl")
        df = spark_thunderduck.createDataFrame(source_data.to_pandas())
        df.write.format("delta").mode("error").save(path)

        def run(spark):
            return spark.read.format("delta").load(path).orderBy("id")

        assert_dataframes_equal(
            run(spark_reference),
            run(spark_thunderduck),
            "delta_ctas",
            ignore_nullable=True,
        )

    @pytest.mark.timeout(120)
    def test_append_to_existing_table(
        self, source_data, tmp_path, spark_thunderduck, spark_reference
    ):
        """Append 2 rows to a pre-existing delta table (bootstrapped via delta-rs).

        Uses write_deltalake for initial creation so this test is independent
        of the CTAS feature.
        """
        path = str(tmp_path / "tbl")

        # Bootstrap initial 3-row table via delta-rs (not via thunderduck)
        initial = pa.table({
            "id":     pa.array([1, 2, 3], type=pa.int32()),
            "name":   pa.array(["alice", "bob", "carol"], type=pa.string()),
            "score":  pa.array([10.0, 20.5, 30.25], type=pa.float64()),
            "region": pa.array(["us", "us", "eu"], type=pa.string()),
            "year":   pa.array([2023, 2024, 2023], type=pa.int32()),
        })
        write_deltalake(path, initial)

        # Append remaining 2 rows via thunderduck
        extra_pandas = source_data.to_pandas().iloc[3:].reset_index(drop=True)
        extra_df = spark_thunderduck.createDataFrame(extra_pandas)
        extra_df.write.format("delta").mode("append").save(path)

        def run(spark):
            return spark.read.format("delta").load(path).orderBy("id")

        assert_dataframes_equal(
            run(spark_reference),
            run(spark_thunderduck),
            "delta_append",
            ignore_nullable=True,
        )

    @pytest.mark.timeout(120)
    def test_partitioned_ctas_write_and_read(
        self, source_data, tmp_path, spark_thunderduck, spark_reference
    ):
        """Partitioned CTAS write (single partition column) with read-back parity."""
        path = str(tmp_path / "tbl")
        df = spark_thunderduck.createDataFrame(source_data.to_pandas())
        df.write.format("delta").mode("error").partitionBy("region").save(path)

        def run(spark):
            return spark.read.format("delta").load(path).orderBy("id")

        assert_dataframes_equal(
            run(spark_reference),
            run(spark_thunderduck),
            "delta_partitioned_ctas",
            ignore_nullable=True,
        )

    @pytest.mark.timeout(120)
    def test_multi_column_partitioned_ctas(
        self, source_data, tmp_path, spark_thunderduck, spark_reference
    ):
        """Partitioned CTAS write (two partition columns) with read-back parity."""
        path = str(tmp_path / "tbl")
        df = spark_thunderduck.createDataFrame(source_data.to_pandas())
        df.write.format("delta").mode("error").partitionBy("region", "year").save(path)

        def run(spark):
            return spark.read.format("delta").load(path).orderBy("id")

        assert_dataframes_equal(
            run(spark_reference),
            run(spark_thunderduck),
            "delta_multi_partitioned_ctas",
            ignore_nullable=True,
        )

    @pytest.mark.timeout(120)
    def test_ctas_error_if_exists_raises(
        self, source_data, tmp_path, spark_thunderduck
    ):
        """Second write to the same path with mode('error') must raise an exception."""
        path = str(tmp_path / "tbl")
        df = spark_thunderduck.createDataFrame(source_data.to_pandas())

        # First write succeeds
        df.write.format("delta").mode("error").save(path)

        # Second write to same path must fail with an "already exists" error
        with pytest.raises(Exception, match="already exists"):
            df.write.format("delta").mode("error").save(path)

    @pytest.mark.timeout(120)
    def test_append_creates_new_rows(
        self, source_data, tmp_path, spark_thunderduck, spark_reference
    ):
        """CTAS 3 rows, then append 2 more; read back via both servers sees all 5."""
        path = str(tmp_path / "tbl")
        pandas_data = source_data.to_pandas()

        # Write first 3 rows via CTAS
        first_df = spark_thunderduck.createDataFrame(pandas_data.iloc[:3].reset_index(drop=True))
        first_df.write.format("delta").mode("error").save(path)

        # Append remaining 2 rows
        rest_df = spark_thunderduck.createDataFrame(pandas_data.iloc[3:].reset_index(drop=True))
        rest_df.write.format("delta").mode("append").save(path)

        def run(spark):
            return spark.read.format("delta").load(path).orderBy("id")

        assert_dataframes_equal(
            run(spark_reference),
            run(spark_thunderduck),
            "delta_append_creates_new_rows",
            ignore_nullable=True,
        )

    @pytest.mark.timeout(120)
    @pytest.mark.skip(
        reason=(
            "CREATE OR REPLACE not supported in bundled duckdb-delta "
            "(lastrk/duckdb-delta d9861a6-build9). Unblock when a newer "
            "duckdb-delta snapshot wires CREATE OR REPLACE through delta-kernel-rs."
        )
    )
    def test_overwrite_write_and_read(
        self, source_data, tmp_path, spark_thunderduck, spark_reference
    ):
        """mode('overwrite') replaces an existing delta table."""
        path = str(tmp_path / "tbl")
        df = spark_thunderduck.createDataFrame(source_data.to_pandas())
        df.write.format("delta").mode("error").save(path)
        df.write.format("delta").mode("overwrite").save(path)

        def run(spark):
            return spark.read.format("delta").load(path).orderBy("id")

        assert_dataframes_equal(
            run(spark_reference),
            run(spark_thunderduck),
            "delta_overwrite",
            ignore_nullable=True,
        )

    @pytest.mark.timeout(120)
    @pytest.mark.skip(
        reason=(
            "CREATE TABLE IF NOT EXISTS not supported in bundled duckdb-delta "
            "(lastrk/duckdb-delta d9861a6-build9). Unblock when a newer "
            "duckdb-delta snapshot wires IF NOT EXISTS through delta-kernel-rs."
        )
    )
    def test_ignore_write_and_read(
        self, source_data, tmp_path, spark_thunderduck, spark_reference
    ):
        """mode('ignore') silently skips the write when the table already exists."""
        path = str(tmp_path / "tbl")
        df = spark_thunderduck.createDataFrame(source_data.to_pandas())
        df.write.format("delta").mode("error").save(path)
        df.write.format("delta").mode("ignore").save(path)

        def run(spark):
            return spark.read.format("delta").load(path).orderBy("id")

        assert_dataframes_equal(
            run(spark_reference),
            run(spark_thunderduck),
            "delta_ignore",
            ignore_nullable=True,
        )
