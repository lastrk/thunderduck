package com.thunderduck.parser;

import com.thunderduck.expression.ArrayLiteralExpression;
import com.thunderduck.expression.BinaryExpression;
import com.thunderduck.expression.CastExpression;
import com.thunderduck.expression.Expression;
import com.thunderduck.expression.FunctionCall;
import com.thunderduck.expression.Literal;
import com.thunderduck.expression.UnresolvedColumn;
import com.thunderduck.generator.SQLGenerator;
import com.thunderduck.logical.LogicalPlan;
import com.thunderduck.logical.Project;
import com.thunderduck.logical.RangeRelation;
import com.thunderduck.logical.TableScan;
import com.thunderduck.runtime.DuckDBRuntime;
import com.thunderduck.runtime.QueryExecutor;
import com.thunderduck.runtime.SparkCompatMode;
import com.thunderduck.schema.SchemaInferrer;
import com.thunderduck.test.TestBase;
import com.thunderduck.test.TestCategories;
import com.thunderduck.types.DecimalType;
import com.thunderduck.types.DoubleType;
import com.thunderduck.types.IntegerType;
import com.thunderduck.types.LongType;
import com.thunderduck.types.StringType;
import com.thunderduck.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Reproduces the user-reported bug: in strict mode,
 * {@code df.createOrReplaceTempView("part")} where {@code df} is the
 * {@code spark.range(...).select(...)} DataFrame built by
 * {@code mri_sandbox_data_jobs.dags.tpch_spark_benchmark.table_jobs.TpcHPartJob}
 * fails with DuckDB binder error
 * {@code "Column 'p_size' referenced that exists in the SELECT clause - but
 * this column cannot be referenced before it is defined"}.
 *
 * <p>The test mirrors the {@code Project(Range, [aliased expressions])} that
 * Spark Connect sends to thunderduck and runs the same {@code CREATE OR
 * REPLACE VIEW "part" AS &lt;generated SQL&gt;} that
 * {@code SparkConnectServiceImpl} would issue.
 */
@TestCategories.Tier1
@TestCategories.Unit
@DisplayName("TPC-H Part view p_size bug repro (DataFrame path)")
public class TpchQuery2BugTest extends TestBase {

    private DuckDBRuntime runtime;
    private QueryExecutor executor;
    private SQLGenerator generator;
    private boolean previousExtensionLoaded;

    @BeforeEach
    public void setUp() {
        runtime = DuckDBRuntime.create("jdbc:duckdb::memory:tpch_part_" + System.nanoTime());
        executor = new QueryExecutor(runtime);
        generator = new SQLGenerator();

        previousExtensionLoaded = SparkCompatMode.isExtensionLoaded();
        SparkCompatMode.setExtensionLoaded(true);

        // Stand-ins for the spark-compat extension functions so the DuckDB
        // binder can resolve them without the native extension being built.
        // The numeric mapping is approximate -- this test asserts on binder
        // behaviour, not on numeric output.
        executor.executeUpdate("CREATE OR REPLACE MACRO spark_xxhash64(a, b) AS hash(a, b)");
        executor.executeUpdate("CREATE OR REPLACE MACRO spark_decimal_div(a, b) AS a / b");
    }

    @AfterEach
    public void tearDown() {
        SparkCompatMode.setExtensionLoaded(previousExtensionLoaded);
        if (runtime != null) {
            runtime.close();
        }
    }

    // ==================== Spark-side helper expressions ====================
    //
    // These mirror the Scala helpers in
    //   mri_sandbox_data_jobs.dags.tpch_spark_benchmark.TpcHGenUtils
    // so the LogicalPlan we build matches what TpcHPartJob would send via
    // Spark Connect.

    private static Expression id() {
        return new UnresolvedColumn("id");
    }

    /** {@code h(id, salt) = pmod(xxhash64(id, salt), Long.MaxValue)} */
    private static Expression h(Expression id, long salt) {
        Expression xx = FunctionCall.of("xxhash64", id, Literal.of(salt), LongType.get());
        return FunctionCall.of("pmod", xx, Literal.of(Long.MAX_VALUE), LongType.get());
    }

    /** {@code pick(arr, n, id, salt) = element_at(arr, ((h(id,salt) % n) + 1).cast(Int))} */
    private static Expression pick(List<Expression> elements, int n, Expression id, long salt) {
        Expression mod = new BinaryExpression(h(id, salt),
            BinaryExpression.Operator.MODULO, Literal.of((long) n));
        Expression idx = new BinaryExpression(mod,
            BinaryExpression.Operator.ADD, Literal.of(1L));
        Expression intIdx = new CastExpression(idx, IntegerType.get());
        return FunctionCall.of("element_at",
            StringType.get(),
            new ArrayLiteralExpression(elements), intIdx);
    }

    /** {@code randL(id, salt, min, max) = ((h(id,salt) % (max-min+1)) + min).cast(Long)} */
    private static Expression randL(Expression id, long salt, long min, long max) {
        Expression mod = new BinaryExpression(h(id, salt),
            BinaryExpression.Operator.MODULO, Literal.of(max - min + 1L));
        Expression add = new BinaryExpression(mod,
            BinaryExpression.Operator.ADD, Literal.of(min));
        return new CastExpression(add, LongType.get());
    }

    /** {@code randI(id, salt, min, max) = ((h(id,salt) % (max-min+1)) + min).cast(Int)} */
    private static Expression randI(Expression id, long salt, int min, int max) {
        Expression mod = new BinaryExpression(h(id, salt),
            BinaryExpression.Operator.MODULO, Literal.of((long) (max - min + 1)));
        Expression add = new BinaryExpression(mod,
            BinaryExpression.Operator.ADD, Literal.of((long) min));
        return new CastExpression(add, IntegerType.get());
    }

    /** Spark {@code .cast("string")}. */
    private static Expression castString(Expression expr) {
        return new CastExpression(expr, StringType.get());
    }

    /** Spark {@code concat(...)}. */
    private static Expression concat(Expression... args) {
        return FunctionCall.of("concat", StringType.get(), args);
    }

    /** Spark {@code concat_ws(sep, ...)}. */
    private static Expression concatWs(String sep, Expression... args) {
        Expression[] all = new Expression[args.length + 1];
        all[0] = Literal.of(sep);
        System.arraycopy(args, 0, all, 1, args.length);
        return FunctionCall.of("concat_ws", StringType.get(), all);
    }

    /** TpcHGenUtils.retailPriceCents(partkey). */
    private static Expression retailPriceCents(Expression partkey) {
        Expression div = new BinaryExpression(partkey,
            BinaryExpression.Operator.DIVIDE, Literal.of(10L));
        Expression divMod = new BinaryExpression(div,
            BinaryExpression.Operator.MODULO, Literal.of(20001L));
        Expression modPart = new BinaryExpression(partkey,
            BinaryExpression.Operator.MODULO, Literal.of(1000L));
        Expression modMul = new BinaryExpression(modPart,
            BinaryExpression.Operator.MULTIPLY, Literal.of(100L));
        Expression sum1 = new BinaryExpression(Literal.of(90000L),
            BinaryExpression.Operator.ADD, divMod);
        return new BinaryExpression(sum1, BinaryExpression.Operator.ADD, modMul);
    }

    /** TpcHGenUtils.retailPrice(partkey). */
    private static Expression retailPrice(Expression partkey) {
        Expression cents = retailPriceCents(partkey);
        Expression centsDouble = new CastExpression(cents, DoubleType.get());
        Expression div = new BinaryExpression(centsDouble,
            BinaryExpression.Operator.DIVIDE, Literal.of(100.0));
        return new CastExpression(div, new DecimalType(12, 2));
    }

    private static List<Expression> lits(String... values) {
        List<Expression> out = new ArrayList<>(values.length);
        for (String v : values) out.add(Literal.of(v));
        return out;
    }

    private LogicalPlan partProjection() {
        Expression id = id();
        Expression mfgrNum = randL(id, 21L, 1L, 5L);
        Expression brndNum = randL(id, 23L, 1L, 5L);

        List<Expression> colors = lits(
            "almond", "antique", "aquamarine", "azure", "beige", "bisque");
        List<Expression> typesSyl1 = lits(
            "STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO");
        List<Expression> typesSyl2 = lits(
            "ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED");
        List<Expression> typesSyl3 = lits("TIN", "NICKEL", "BRASS", "STEEL", "COPPER");
        List<Expression> containerSizes = lits("SM", "LG", "MED", "JUMBO", "WRAP");
        List<Expression> containerTypes = lits(
            "CASE", "BOX", "BAG", "JAR", "PACK", "PKG", "CAN", "DRUM");

        List<Expression> projections = new ArrayList<>(Arrays.asList(
            new CastExpression(id, LongType.get()),
            concatWs(" ",
                pick(colors, colors.size(), id, 200L),
                pick(colors, colors.size(), id, 201L),
                pick(colors, colors.size(), id, 202L),
                pick(colors, colors.size(), id, 203L),
                pick(colors, colors.size(), id, 204L)),
            concat(Literal.of("Manufacturer#"), castString(mfgrNum)),
            concat(Literal.of("Brand#"), castString(mfgrNum), castString(brndNum)),
            concatWs(" ",
                pick(typesSyl1, typesSyl1.size(), id, 25L),
                pick(typesSyl2, typesSyl2.size(), id, 27L),
                pick(typesSyl3, typesSyl3.size(), id, 29L)),
            randI(id, 31L, 1, 50),
            concatWs(" ",
                pick(containerSizes, containerSizes.size(), id, 33L),
                pick(containerTypes, containerTypes.size(), id, 35L)),
            retailPrice(id),
            concat(Literal.of("part comment "), castString(id))
        ));
        List<String> aliases = Arrays.asList(
            "p_partkey", "p_name", "p_mfgr", "p_brand", "p_type",
            "p_size", "p_container", "p_retailprice", "p_comment"
        );

        return new Project(new RangeRelation(1L, 11L, 1L), projections, aliases);
    }

    private void runViewCreate(LogicalPlan plan, String displayName) {
        String selectSQL = generator.generate(plan);
        String createViewSQL = "CREATE OR REPLACE VIEW \"part\" AS " + selectSQL;

        System.out.println("==== " + displayName + " ====");
        System.out.println(createViewSQL);
        System.out.println("====".repeat(15));

        assertThat(selectSQL).isNotBlank();
        assertThatCode(() -> executor.execute(createViewSQL))
            .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("createOrReplaceTempView('part') with the TpcHPartJob projection must produce binder-clean SQL")
    public void createPartViewDoesNotTripBinder() throws Exception {
        runViewCreate(partProjection(), "Generated CREATE VIEW SQL (direct projection)");
    }

    // ==================== Parquet-read variants ====================
    //
    // In the user's real pipeline, `datasets(TpcHPartJob.name)` is most likely
    // a parquet read (the upstream job's output materialised to storage), not
    // `spark.range(...).select(...)`. Schema inference + downstream
    // re-projection runs over that read DataFrame.
    //
    // Defaults to tests/integration/tpch_sf001/part.parquet (TpcH part schema
    // already has p_size INTEGER). Override with:
    //   -Dthunderduck.test.partParquet=/abs/path/to/sample.parquet

    private static final String PART_PARQUET_PROP = "thunderduck.test.partParquet";
    private static final String DEFAULT_PART_PARQUET =
        "tests/integration/tpch_sf001/part.parquet";

    private static Path resolvePartParquet() {
        String override = System.getProperty(PART_PARQUET_PROP);
        Path p = (override != null && !override.isBlank())
            ? Paths.get(override)
            : Paths.get(System.getProperty("user.dir")).resolve(DEFAULT_PART_PARQUET);
        // tests module runs with user.dir = .../thunderduck/tests; fall back
        // to the workspace root so the default path also resolves there.
        if (!Files.exists(p)) {
            Path workspace = Paths.get(System.getProperty("user.dir")).getParent();
            if (workspace != null) {
                Path alt = workspace.resolve(DEFAULT_PART_PARQUET);
                if (Files.exists(alt)) return alt;
            }
        }
        return p;
    }

    static boolean partParquetAvailable() {
        return Files.exists(resolvePartParquet());
    }

    private TableScan partParquetScan() {
        String path = resolvePartParquet().toAbsolutePath().toString();
        SchemaInferrer inferrer = new SchemaInferrer(runtime.getConnection());
        StructType schema = inferrer.inferSchema(
            "SELECT * FROM read_parquet('" + path.replace("'", "''") + "')");
        return new TableScan(path, TableScan.TableFormat.PARQUET, schema);
    }

    @Test
    @DisplayName("Parquet-read 'part' view: plain createOrReplaceTempView")
    @EnabledIf("partParquetAvailable")
    public void parquetReadPlainView() throws Exception {
        runViewCreate(partParquetScan(), "CREATE VIEW SQL (parquet read, no projection)");
    }

    @Test
    @DisplayName("Parquet-read 'part' view: re-projection by column name (declared-attribute enforcement)")
    @EnabledIf("partParquetAvailable")
    public void parquetReadReprojected() throws Exception {
        // Mirrors: spark.read.parquet(...).select(declaredAttributes.map(a => col(a.name)): _*)
        List<Expression> cols = new ArrayList<>(Arrays.asList(
            new UnresolvedColumn("p_partkey"),
            new UnresolvedColumn("p_name"),
            new UnresolvedColumn("p_mfgr"),
            new UnresolvedColumn("p_brand"),
            new UnresolvedColumn("p_type"),
            new UnresolvedColumn("p_size"),
            new UnresolvedColumn("p_container"),
            new UnresolvedColumn("p_retailprice"),
            new UnresolvedColumn("p_comment")
        ));
        List<String> aliases = Arrays.asList(
            "p_partkey", "p_name", "p_mfgr", "p_brand", "p_type",
            "p_size", "p_container", "p_retailprice", "p_comment"
        );
        LogicalPlan plan = new Project(partParquetScan(), cols, aliases);
        runViewCreate(plan, "CREATE VIEW SQL (parquet read, col-by-name re-projection)");
    }

    /**
     * Round-trips a Project(Cast-without-alias, Read(parquet)) through
     * thunderduck's write path. This is the suspected root cause of the
     * user-reported failures: when a projection contains a {@code Cast}
     * expression with no explicit alias, thunderduck's auto-naming uses
     * {@code CastExpression.toSQL()} — which in strict mode emits
     * {@code CAST(TRUNC(CAST(x AS DOUBLE)) AS TYPE)}. That full string ends
     * up as the parquet column name, so downstream reads can no longer find
     * the original column.
     *
     * <p>The user's failing log line, captured verbatim:
     * <pre>
     * CREATE OR REPLACE VIEW "lineitem" AS SELECT
     *   l_orderkey AS "l_orderkey", ...,
     *   l_linenumber AS "l_linenumber", ...
     * FROM read_parquet('s3://...')
     * </pre>
     * The s3 file ({@code ~/data_0.parquet} when shared by the user) has
     * column 4 literally named
     * {@code CAST(TRUNC(CAST(l_linenumber AS DOUBLE)) AS LONG)} — not
     * {@code l_linenumber}. DuckDB cannot bind the bare {@code l_linenumber}
     * column reference in the SELECT, falls back to the lateral SELECT
     * alias defined at the same position, and emits the forward-reference
     * binder error.
     */
    @Test
    @DisplayName("Write-then-read round-trip: Cast without explicit alias must preserve the source column name in parquet")
    public void parquetWriteThenReadKeepsColumnName() throws Exception {
        Path src = Files.createTempFile("src_", ".parquet");
        Files.delete(src);
        Path dst = Files.createTempFile("dst_", ".parquet");
        Files.delete(dst);
        try {
            // 1. Stage an upstream parquet that mirrors TpcHLineItemJob's output:
            //    integer l_linenumber after BIGINT primary keys.
            executor.executeUpdate(
                "COPY (SELECT " +
                "  CAST(1 AS BIGINT)  AS l_orderkey, " +
                "  CAST(1 AS BIGINT)  AS l_partkey, " +
                "  CAST(1 AS BIGINT)  AS l_suppkey, " +
                "  CAST(1 AS INTEGER) AS l_linenumber " +
                ") TO '" + src.toAbsolutePath() + "' (FORMAT 'parquet')");

            TableScan scan = new TableScan(
                src.toAbsolutePath().toString(),
                TableScan.TableFormat.PARQUET,
                new SchemaInferrer(runtime.getConnection())
                    .inferSchema("SELECT * FROM read_parquet('" + src.toAbsolutePath() + "')"));

            // 2. Build Project(Read, [Cast(col, Long) NO ALIAS for each column]).
            //    This is the shape RelationConverter produces when the upstream
            //    Spark DataFrame applies casts WITHOUT explicit `.alias(c)`.
            List<Expression> projections = new ArrayList<>(Arrays.asList(
                new CastExpression(new UnresolvedColumn("l_orderkey"), LongType.get()),
                new CastExpression(new UnresolvedColumn("l_partkey"), LongType.get()),
                new CastExpression(new UnresolvedColumn("l_suppkey"), LongType.get()),
                new CastExpression(new UnresolvedColumn("l_linenumber"), LongType.get())
            ));
            List<String> aliases = Arrays.asList(null, null, null, null);
            LogicalPlan plan = new Project(scan, projections, aliases);

            // 3. Run the same COPY ... TO ... pipeline SparkConnectServiceImpl uses
            //    for df.write.parquet(...).
            String inputSQL = generator.generate(plan);
            String copySQL = "COPY (" + inputSQL + ") TO '" + dst.toAbsolutePath() + "' (FORMAT PARQUET)";

            System.out.println("==== Generated COPY SQL ====");
            System.out.println(copySQL);
            System.out.println("============================");

            executor.execute(copySQL);

            // 4. Inspect the written parquet's schema. The bug surfaces here:
            //    column 4 ends up named "CAST(TRUNC(CAST(l_linenumber AS DOUBLE)) AS LONG)"
            //    instead of "l_linenumber".
            var written = new SchemaInferrer(runtime.getConnection())
                .inferSchema("SELECT * FROM read_parquet('" + dst.toAbsolutePath() + "')");
            System.out.println("==== Written parquet column names ====");
            for (int i = 0; i < written.size(); i++) {
                System.out.println("  [" + i + "] " + written.fieldAt(i).name());
            }
            System.out.println("=======================================");

            // 5. The fix's invariant: no strict-mode runtime shim (TRUNC, the
            //    CAST AS DOUBLE intermediate) leaks into the parquet column
            //    names. Spark itself names a bare col(c).cast(T) as
            //    "CAST(c AS T)" -- which is what we now produce -- so callers
            //    must still alias the projection for round-trippable column
            //    names. The contract here is just: do not emit thunderduck's
            //    internal Spark-compat wrappers as column identifiers.
            for (int i = 0; i < written.size(); i++) {
                String name = written.fieldAt(i).name();
                assertThat(name)
                    .as("parquet column %d (%s) must not contain TRUNC", i, name)
                    .doesNotContain("TRUNC");
                assertThat(name)
                    .as("parquet column %d (%s) must not contain CAST AS DOUBLE", i, name)
                    .doesNotContain("AS DOUBLE");
            }
        } finally {
            Files.deleteIfExists(src);
            Files.deleteIfExists(dst);
        }
    }

    /**
     * If the user has dropped their actual failing parquet at
     * {@code ~/data_0.parquet} (or set {@code -Dthunderduck.test.userParquet=...}),
     * replays the verbatim CREATE VIEW SQL from the production log against
     * that exact file. Skipped when the file is absent.
     */
    private static final String USER_PARQUET_PROP = "thunderduck.test.userParquet";
    private static final String DEFAULT_USER_PARQUET =
        System.getProperty("user.home") + "/data_0.parquet";

    static boolean userParquetAvailable() {
        String override = System.getProperty(USER_PARQUET_PROP);
        Path p = (override != null && !override.isBlank())
            ? Paths.get(override) : Paths.get(DEFAULT_USER_PARQUET);
        return Files.exists(p);
    }

    /**
     * Confirms the user-visible failure mode against the actual parquet they
     * shared. The parquet was written by an OLDER thunderduck build that
     * leaked {@code CAST(TRUNC(CAST(... AS DOUBLE)) AS LONG)} into the
     * column name (e.g. for {@code l_linenumber}). The CastExpression fix in
     * this commit prevents that from happening on new writes, but existing
     * parquet files keep their broken column names until they are
     * regenerated. This test documents the read-side symptom on bad data.
     */
    @Test
    @DisplayName("Pre-fix bad data: user's existing parquet still reproduces the binder error until regenerated")
    @EnabledIf("userParquetAvailable")
    public void preFixBadDataStillFailsUntilRegenerated() throws Exception {
        String override = System.getProperty(USER_PARQUET_PROP);
        String parquet = (override != null && !override.isBlank())
            ? Paths.get(override).toAbsolutePath().toString()
            : Paths.get(DEFAULT_USER_PARQUET).toAbsolutePath().toString();

        // Byte-for-byte from the user's server log (s3 path swapped for the
        // shared sample).
        String createViewSQL =
            "CREATE OR REPLACE VIEW \"lineitem\" AS SELECT " +
            "l_orderkey AS \"l_orderkey\", " +
            "l_partkey AS \"l_partkey\", " +
            "l_suppkey AS \"l_suppkey\", " +
            "l_linenumber AS \"l_linenumber\", " +
            "l_quantity AS \"l_quantity\", " +
            "l_extendedprice AS \"l_extendedprice\", " +
            "l_discount AS \"l_discount\", " +
            "l_tax AS \"l_tax\", " +
            "l_returnflag AS \"l_returnflag\", " +
            "l_linestatus AS \"l_linestatus\", " +
            "l_shipdate AS \"l_shipdate\", " +
            "l_commitdate AS \"l_commitdate\", " +
            "l_receiptdate AS \"l_receiptdate\", " +
            "l_shipinstruct AS \"l_shipinstruct\", " +
            "l_shipmode AS \"l_shipmode\", " +
            "l_comment AS \"l_comment\" " +
            "FROM read_parquet('" + parquet + "')";

        System.out.println("==== Verbatim user-log CREATE VIEW SQL ====");
        System.out.println(createViewSQL);
        System.out.println("===========================================");

        // The pre-existing parquet's column names still contain the broken
        // SQL string; downstream reads keep failing with the same DuckDB
        // binder error until the data is rewritten by a fixed thunderduck.
        Throwable thrown = catchThrowable(() -> executor.execute(createViewSQL));
        assertThat(thrown)
            .isNotNull()
            .hasMessageContaining("Binder Error")
            .hasMessageContaining("l_linenumber")
            .hasMessageContaining("cannot be referenced before it is defined");
    }

    @Test
    @DisplayName("Parquet-read 'part' view: cast-each-column-to-itself (the suspected withColumn-style trigger)")
    @EnabledIf("partParquetAvailable")
    public void parquetReadCastToSameName() throws Exception {
        // Mirrors a common enforcement pattern where every column is cast and
        // re-aliased to its own name. The generated SQL ends up with
        // `CAST(p_size AS INTEGER) AS "p_size"` in the same SELECT level --
        // exactly the lateral-alias shape DuckDB's binder rejects.
        TableScan scan = partParquetScan();
        List<Expression> cols = new ArrayList<>(Arrays.asList(
            new CastExpression(new UnresolvedColumn("p_partkey"), LongType.get()),
            new CastExpression(new UnresolvedColumn("p_name"), StringType.get()),
            new CastExpression(new UnresolvedColumn("p_mfgr"), StringType.get()),
            new CastExpression(new UnresolvedColumn("p_brand"), StringType.get()),
            new CastExpression(new UnresolvedColumn("p_type"), StringType.get()),
            new CastExpression(new UnresolvedColumn("p_size"), IntegerType.get()),
            new CastExpression(new UnresolvedColumn("p_container"), StringType.get()),
            new CastExpression(new UnresolvedColumn("p_retailprice"), new DecimalType(12, 2)),
            new CastExpression(new UnresolvedColumn("p_comment"), StringType.get())
        ));
        List<String> aliases = Arrays.asList(
            "p_partkey", "p_name", "p_mfgr", "p_brand", "p_type",
            "p_size", "p_container", "p_retailprice", "p_comment"
        );
        LogicalPlan plan = new Project(scan, cols, aliases);
        runViewCreate(plan, "CREATE VIEW SQL (parquet read, cast-to-same-alias)");
    }

    @Test
    @DisplayName("Re-projecting by declared attribute names (the framework's enforce-schema step) must also be binder-clean")
    public void reprojectedPartViewDoesNotTripBinder() throws Exception {
        // Some job frameworks re-project the user's DataFrame by the declared
        // attribute names before storing/exposing it, e.g.:
        //   val out = job.query(...).select(declaredAttributes.map(a => col(a.name)): _*)
        // This produces a nested Project: Project(Project(Range, [...]), [col(p_partkey), ..., col(p_size), ...])
        LogicalPlan inner = partProjection();
        List<Expression> outerCols = new ArrayList<>(Arrays.asList(
            new UnresolvedColumn("p_partkey"),
            new UnresolvedColumn("p_name"),
            new UnresolvedColumn("p_mfgr"),
            new UnresolvedColumn("p_brand"),
            new UnresolvedColumn("p_type"),
            new UnresolvedColumn("p_size"),
            new UnresolvedColumn("p_container"),
            new UnresolvedColumn("p_retailprice"),
            new UnresolvedColumn("p_comment")
        ));
        List<String> outerAliases = Arrays.asList(
            "p_partkey", "p_name", "p_mfgr", "p_brand", "p_type",
            "p_size", "p_container", "p_retailprice", "p_comment"
        );
        LogicalPlan plan = new Project(inner, outerCols, outerAliases);

        runViewCreate(plan, "Generated CREATE VIEW SQL (nested re-projection)");
    }
}
