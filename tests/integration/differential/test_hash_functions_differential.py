"""
Differential tests for Spark hash() and xxhash64() functions.

These functions are strict-mode only — they require the thdck_spark_funcs
ext4 extension which provides bit-for-bit Spark-parity implementations
(spark_hash and spark_xxhash64). Skipped in relaxed mode.
"""

import sys
from pathlib import Path

import pytest
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


sys.path.insert(0, str(Path(__file__).parent.parent))
from utils.dataframe_diff import assert_dataframes_equal


def _create_mixed_data(spark, view_name="hash_data"):
    data = [
        (1, 10, 100, "foo", 1.5),
        (2, 20, 200, "bar", 2.5),
        (3, 30, 300, "baz", 3.5),
        (4, None, None, None, None),
        (5, -1, -1, "", 0.0),
    ]
    schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("i", IntegerType()),
        StructField("l", LongType()),
        StructField("s", StringType()),
        StructField("d", DoubleType()),
    ])
    df = spark.createDataFrame(data, schema)
    df.createOrReplaceTempView(view_name)
    return df


@pytest.mark.differential
@pytest.mark.skip_relaxed(reason="hash() requires strict mode (ext4 extension)")
class TestHashFunctions_Differential:
    """Differential tests for Spark hash() — bit-for-bit parity via spark_hash."""

    @pytest.mark.timeout(30)
    def test_hash_single_int_column(self, spark_reference, spark_thunderduck):
        """hash(i) over INTEGER column including a NULL row."""
        def run_test(spark):
            _create_mixed_data(spark)
            return spark.sql("SELECT id, hash(i) AS h FROM hash_data ORDER BY id")

        ref = run_test(spark_reference)
        td = run_test(spark_thunderduck)
        assert_dataframes_equal(ref, td, "hash_int", ignore_nullable=True)

    @pytest.mark.timeout(30)
    def test_hash_single_string_column(self, spark_reference, spark_thunderduck):
        """hash(s) over STRING column including empty + NULL."""
        def run_test(spark):
            _create_mixed_data(spark)
            return spark.sql("SELECT id, hash(s) AS h FROM hash_data ORDER BY id")

        ref = run_test(spark_reference)
        td = run_test(spark_thunderduck)
        assert_dataframes_equal(ref, td, "hash_string", ignore_nullable=True)

    @pytest.mark.timeout(30)
    def test_hash_single_double_column(self, spark_reference, spark_thunderduck):
        """hash(d) over DOUBLE column."""
        def run_test(spark):
            _create_mixed_data(spark)
            return spark.sql("SELECT id, hash(d) AS h FROM hash_data ORDER BY id")

        ref = run_test(spark_reference)
        td = run_test(spark_thunderduck)
        assert_dataframes_equal(ref, td, "hash_double", ignore_nullable=True)

    @pytest.mark.timeout(30)
    def test_hash_multi_column_variadic(self, spark_reference, spark_thunderduck):
        """hash(i, l, s, d) variadic across multiple types + NULL row."""
        def run_test(spark):
            _create_mixed_data(spark)
            return spark.sql("SELECT id, hash(i, l, s, d) AS h FROM hash_data ORDER BY id")

        ref = run_test(spark_reference)
        td = run_test(spark_thunderduck)
        assert_dataframes_equal(ref, td, "hash_variadic", ignore_nullable=True)


@pytest.mark.differential
@pytest.mark.skip_relaxed(reason="xxhash64() requires strict mode (ext4 extension)")
class TestXxhash64_Differential:
    """Differential tests for Spark xxhash64() — bit-for-bit parity via spark_xxhash64."""

    @pytest.mark.timeout(30)
    def test_xxhash64_single_int_column(self, spark_reference, spark_thunderduck):
        """xxhash64(i) over INTEGER column including a NULL row."""
        def run_test(spark):
            _create_mixed_data(spark)
            return spark.sql("SELECT id, xxhash64(i) AS h FROM hash_data ORDER BY id")

        ref = run_test(spark_reference)
        td = run_test(spark_thunderduck)
        assert_dataframes_equal(ref, td, "xxhash64_int", ignore_nullable=True)

    @pytest.mark.timeout(30)
    def test_xxhash64_single_string_column(self, spark_reference, spark_thunderduck):
        """xxhash64(s) over STRING column including empty + NULL."""
        def run_test(spark):
            _create_mixed_data(spark)
            return spark.sql("SELECT id, xxhash64(s) AS h FROM hash_data ORDER BY id")

        ref = run_test(spark_reference)
        td = run_test(spark_thunderduck)
        assert_dataframes_equal(ref, td, "xxhash64_string", ignore_nullable=True)

    @pytest.mark.timeout(30)
    def test_xxhash64_multi_column_variadic(self, spark_reference, spark_thunderduck):
        """xxhash64(i, l, s, d) variadic across multiple types + NULL row."""
        def run_test(spark):
            _create_mixed_data(spark)
            return spark.sql("SELECT id, xxhash64(i, l, s, d) AS h FROM hash_data ORDER BY id")

        ref = run_test(spark_reference)
        td = run_test(spark_thunderduck)
        assert_dataframes_equal(ref, td, "xxhash64_variadic", ignore_nullable=True)
