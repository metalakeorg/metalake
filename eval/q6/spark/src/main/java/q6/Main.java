package q6;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.DeleteOrphanFiles;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.spark.actions.DeleteOrphanFilesSparkAction;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.delta.DeltaLog;

/**
 * q6-spark: Delta Lake's and Iceberg's side of experiment Q6, on Spark in this process.
 *
 * <pre>
 *   q6-spark table --system D|I --batch B (cell)  D: the checkpoint of the log q6-tool wrote; I: the table; both read back
 *   q6-spark serve --system D|I (cell)            the system's cleanup, once per line of stdin
 * </pre>
 *
 * where (cell) is --layout flat|partitioned --files N --seed S --out s3://bucket/q6. The answers are q6-tool's: one JSON
 * line each, on stdout. Iceberg's catalog is PostgreSQL's: Q6_ICEBERG_JDBC, its user Q6_ICEBERG_USER, its password
 * PGPASSWORD. Q6_S3_ENDPOINT names a store that is not AWS's; Q6_SHUFFLE_PARTITIONS sets Spark's shuffle
 * partitions, 200 when it does not, and Q6_LISTING_TASKS the tasks VACUUM lists with, 10,000 when it does not.
 */
public final class Main {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final long ROWS = 1_000_000L;
  private static final long BYTES = 100_000_000L;
  private static final long Y_MAX = (1L << 20) - 1;

  public static void main(String[] argv) {
    int code = 0;
    try {
      Names.check();
      Map<String, String> a = parse(argv);
      Names cell =
          Names.of(need(a, "out"), need(a, "system"), need(a, "layout"), number(a, "files"), number(a, "seed"));
      SparkSession spark = spark(cell);
      Map<String, Object> answer =
          switch (argv[0]) {
            case "table" -> cell.system().equals("D") ? deltaTable(spark, cell) : icebergTable(cell, number(a, "batch"));
            case "serve" -> serve(spark, cell, Boolean.parseBoolean(a.getOrDefault("prefix-listing", "false")));
            default -> throw new IllegalArgumentException("no command " + argv[0]);
          };
      say(answer);
      code = Boolean.FALSE.equals(answer.get("ok")) ? 1 : 0;
    } catch (Throwable e) {
      e.printStackTrace(System.err);
      Map<String, Object> error = new LinkedHashMap<>();
      error.put("error", describe(e));
      error.put("ok", false);
      say(error);
      code = 2;
    }
    System.out.flush();
    Runtime.getRuntime().halt(code);
  }

  // ---- the session ----

  private static SparkSession spark(Names cell) {
    SparkSession.Builder b =
        SparkSession.builder()
            .master("local[*]")
            .appName("q6")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.maxResultSize", "0")
            .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.endpoint.region", region());
    if (cell.system().equals("D")) {
      b =
          b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
              .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
              .config("spark.databricks.delta.vacuum.parallelDelete.enabled", "true");
    }
    if (System.getenv("Q6_SHUFFLE_PARTITIONS") != null) {
      b = b.config("spark.sql.shuffle.partitions", System.getenv("Q6_SHUFFLE_PARTITIONS"));
    }
    if (System.getenv("Q6_LISTING_TASKS") != null) {
      b = b.config("spark.sql.sources.parallelPartitionDiscovery.parallelism", System.getenv("Q6_LISTING_TASKS"));
    }
    String endpoint = System.getenv("Q6_S3_ENDPOINT");
    if (endpoint != null) {
      b =
          b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
              .config("spark.hadoop.fs.s3a.path.style.access", "true")
              .config("spark.hadoop.fs.s3a.connection.ssl.enabled", String.valueOf(endpoint.startsWith("https")));
    }
    return b.getOrCreate();
  }

  private static String region() {
    return System.getenv().getOrDefault("AWS_REGION", "us-east-1");
  }

  // ---- Delta Lake ----

  private static String deltaRoot(Names cell) {
    return cell.root().replaceFirst("^s3://", "s3a://");
  }

  private static Map<String, Object> deltaTable(SparkSession spark, Names cell) {
    DeltaLog.forTable(spark, deltaRoot(cell)).checkpoint();
    List<String> files = new ArrayList<>();
    String prefix = deltaRoot(cell) + "/";
    for (String file : spark.read().format("delta").load(deltaRoot(cell)).inputFiles()) {
      files.add(file.substring(prefix.length()));
    }
    return held(cell, files);
  }

  // ---- Iceberg ----

  private static Map<String, String> icebergProperties(Names cell) {
    Map<String, String> p = new HashMap<>();
    p.put("uri", need(System.getenv(), "Q6_ICEBERG_JDBC"));
    p.put("jdbc.user", need(System.getenv(), "Q6_ICEBERG_USER"));
    if (System.getenv("PGPASSWORD") != null) {
      p.put("jdbc.password", System.getenv("PGPASSWORD"));
    }
    p.put("jdbc.schema-version", "V1");
    p.put("warehouse", cell.root());
    p.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
    p.put("client.region", region());
    p.put("s3.delete.batch-size", "1000");
    if (System.getenv("Q6_S3_ENDPOINT") != null) {
      p.put("s3.endpoint", System.getenv("Q6_S3_ENDPOINT"));
      p.put("s3.path-style-access", "true");
    }
    return p;
  }

  private static Catalog icebergCatalog(Names cell) {
    return CatalogUtil.loadCatalog(
        "org.apache.iceberg.jdbc.JdbcCatalog", "q6", icebergProperties(cell), new Configuration());
  }

  private static TableIdentifier icebergName(Names cell) {
    return TableIdentifier.of("bench", cell.layout() + "_" + cell.files());
  }

  private static Map<String, Object> icebergTable(Names cell, long batch) throws Exception {
    Catalog catalog = icebergCatalog(cell);
    Namespace bench = Namespace.of("bench");
    if (!((SupportsNamespaces) catalog).namespaceExists(bench)) {
      ((SupportsNamespaces) catalog).createNamespace(bench);
    }
    List<Types.NestedField> fields =
        new ArrayList<>(
            List.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.required(2, "x", Types.DoubleType.get()),
                Types.NestedField.required(3, "y", Types.LongType.get()),
                Types.NestedField.required(4, "s", Types.StringType.get())));
    if (cell.partitioned()) {
      fields.add(Types.NestedField.optional(5, "p", Types.IntegerType.get()));
    }
    Schema schema = new Schema(fields);
    PartitionSpec spec =
        cell.partitioned() ? PartitionSpec.builderFor(schema).identity("p").build() : PartitionSpec.unpartitioned();
    // An earlier session's metadata would be orphans of this one's table.
    try (S3FileIO io = new S3FileIO()) {
      io.initialize(icebergProperties(cell));
      io.deletePrefix(cell.root() + "/metadata/");
    }
    Table table = catalog.buildTable(icebergName(cell), schema).withPartitionSpec(spec).withLocation(cell.root()).create();
    for (long start = 0; start < cell.files(); start += batch) {
      AppendFiles append = table.newAppend();
      for (long i = start; i < Math.min(start + batch, cell.files()); i++) {
        append.appendFile(icebergFile(table, cell, i));
      }
      append.commit();
    }
    table.refresh();
    List<String> files = new ArrayList<>();
    String prefix = cell.root() + "/";
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        files.add(task.file().location().substring(prefix.length()));
      }
    }
    return held(cell, files);
  }

  private static DataFile icebergFile(Table table, Names cell, long i) {
    Map<Integer, Long> values = Map.of(1, ROWS, 2, ROWS, 3, ROWS, 4, ROWS);
    Map<Integer, Long> nulls = Map.of(1, 0L, 2, 0L, 3, 0L, 4, 0L);
    Map<Integer, ByteBuffer> lower =
        Map.of(
            1, bound(Types.LongType.get(), i * ROWS),
            2, bound(Types.DoubleType.get(), 0.0d),
            3, bound(Types.LongType.get(), 0L),
            4, bound(Types.StringType.get(), "0000000000000000"));
    Map<Integer, ByteBuffer> upper =
        Map.of(
            1, bound(Types.LongType.get(), (i + 1) * ROWS - 1),
            2, bound(Types.DoubleType.get(), 1.0d),
            3, bound(Types.LongType.get(), Y_MAX),
            4, bound(Types.StringType.get(), "ffffffffffffffff"));
    DataFiles.Builder file =
        DataFiles.builder(table.spec())
            .withPath(cell.root() + "/" + cell.live(i))
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(BYTES)
            .withMetrics(new Metrics(ROWS, null, values, nulls, Map.of(2, 0L), lower, upper));
    if (cell.partitioned()) {
      file.withPartitionPath("p=" + i % Names.PARTITIONS);
    }
    return file.build();
  }

  private static ByteBuffer bound(Type type, Object value) {
    return Conversions.toByteBuffer(type, value);
  }

  // ---- the runs ----

  /** A cleanup, and how many files the system says it deleted: null when it does not say. */
  private interface Cleanup {
    Long run() throws Exception;
  }

  private static Map<String, Object> serve(SparkSession spark, Names cell, boolean prefixListing) throws Exception {
    Cleanup cleanup;
    if (cell.system().equals("D")) {
      String vacuum = "VACUUM delta.`" + deltaRoot(cell) + "` RETAIN 0 HOURS";
      cleanup =
          () -> {
            spark.sql(vacuum).collectAsList();
            return null;
          };
    } else {
      Catalog catalog = icebergCatalog(cell);
      cleanup =
          () -> {
            Table table = catalog.loadTable(icebergName(cell));
            DeleteOrphanFilesSparkAction action =
                SparkActions.get(spark).deleteOrphanFiles(table).olderThan(System.currentTimeMillis());
            DeleteOrphanFiles.Result result = action.usePrefixListing(prefixListing).execute();
            long deleted = 0;
            for (String ignored : result.orphanFileLocations()) {
              deleted++;
            }
            return deleted;
          };
    }
    Map<String, Object> ready = new LinkedHashMap<>();
    ready.put("event", "ready");
    ready.put("system", cell.system());
    say(ready);
    BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
    long served = 0;
    for (String line = in.readLine(); line != null; line = in.readLine()) {
      long run = JSON.readTree(line).get("run").asLong();
      S3Counter.reset();
      Long deleted = null;
      String error = null;
      long started = System.nanoTime();
      try {
        deleted = cleanup.run();
      } catch (Exception e) {
        e.printStackTrace(System.err);
        error = describe(e);
      }
      long ended = System.nanoTime();
      Long first = S3Counter.firstDelete();
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("event", "clean");
      m.put("system", cell.system());
      m.put("run", run);
      m.put("ok", error == null);
      m.put("error", error);
      m.put("deleted", deleted);
      m.put("t_clean_ms", (ended - started) / 1e6);
      m.put("t_find_ms", first == null ? null : (first - started) / 1e6);
      m.put("s3_find", S3Counter.beforeFirstDelete());
      m.put("s3", S3Counter.all());
      m.put("pg", null);
      say(m);
      served++;
    }
    Map<String, Object> end = new LinkedHashMap<>();
    end.put("event", "end");
    end.put("runs", served);
    return end;
  }

  // ---- plumbing ----

  /** The files a table holds, as its own reader names them. */
  private static Map<String, Object> held(Names cell, List<String> files) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("files", files.size());
    m.put("sha256", Names.checksum(files));
    m.put("ok", files.size() == cell.files() && new HashSet<>(files).size() == files.size());
    return m;
  }

  private static String describe(Throwable e) {
    StringBuilder chain = new StringBuilder(e.toString());
    for (Throwable c = e.getCause(); c != null; c = c.getCause()) {
      chain.append(": ").append(c);
    }
    return chain.toString();
  }

  private static Map<String, String> parse(String[] argv) {
    if (argv.length == 0) {
      throw new IllegalArgumentException("table or serve, then the cell");
    }
    Map<String, String> m = new HashMap<>();
    for (int i = 1; i + 1 < argv.length; i += 2) {
      m.put(argv[i].substring(2), argv[i + 1]);
    }
    return m;
  }

  private static String need(Map<String, String> m, String key) {
    String v = m.get(key);
    if (v == null) {
      throw new IllegalArgumentException(key + " is required");
    }
    return v;
  }

  private static long number(Map<String, String> m, String key) {
    return Long.parseLong(need(m, key));
  }

  private static void say(Map<String, Object> m) {
    try {
      System.out.println(JSON.writeValueAsString(m));
      System.out.flush();
    } catch (java.io.IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
