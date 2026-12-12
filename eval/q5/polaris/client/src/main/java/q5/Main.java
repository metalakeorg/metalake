package q5;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedWriter;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/** Case P of Q5: seed, run and check one block of k tables on Polaris through Iceberg's RESTCatalog. */
public final class Main {
  private static final ObjectMapper JSON = new ObjectMapper();

  static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "x", Types.DoubleType.get()),
          Types.NestedField.required(3, "y", Types.LongType.get()),
          Types.NestedField.required(4, "s", Types.StringType.get()));

  static final long ROWS = 1_000_000L;
  static final long BYTES = 100_000_000L;

  public static void main(String[] argv) {
    // stdout carries the answer alone; Iceberg's and the SDK's logs go to stderr, warnings only
    System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "warn");
    System.setProperty("org.slf4j.simpleLogger.logFile", "System.err");
    // S3FileIO warns once per table that Hadoop metrics are absent; they are not used
    System.setProperty("org.slf4j.simpleLogger.log.org.apache.iceberg.aws.s3.S3FileIO", "error");
    int code;
    try {
      if (argv.length == 0) {
        throw new IllegalArgumentException("usage: seed|run|check --uri .. --warehouse .. --credential ..");
      }
      Map<String, String> a = parse(argv);
      Map<String, Object> answer =
          switch (argv[0]) {
            case "seed" -> seed(a);
            case "run" -> run(a);
            case "check" -> check(a);
            default -> throw new IllegalArgumentException("unknown command " + argv[0]);
          };
      print(answer);
      code = Boolean.TRUE.equals(answer.get("ok")) ? 0 : 1;
    } catch (Throwable e) {
      e.printStackTrace(System.err);
      Map<String, Object> err = new LinkedHashMap<>();
      err.put("error", describe(e));
      print(err);
      code = 2;
    }
    System.out.flush();
    System.exit(code);
  }

  // ---- commands ----

  static Map<String, Object> seed(Map<String, String> a) throws Exception {
    int k = intArg(a, "k");
    Namespace ns = Namespace.of(req(a, "namespace"));
    long t0 = System.nanoTime();
    try (RESTCatalog catalog = catalog(a)) {
      try {
        catalog.createNamespace(ns);
      } catch (AlreadyExistsException e) {
        // a rerun of seed on an existing namespace is checked below, not refused here
      }
      for (int j = 0; j < k; j++) {
        TableIdentifier id = TableIdentifier.of(ns, name(j));
        if (!catalog.tableExists(id)) {
          catalog
              .buildTable(id, SCHEMA)
              .withPartitionSpec(PartitionSpec.unpartitioned())
              .withProperty(TableProperties.FORMAT_VERSION, "2")
              .create();
        }
      }
      int good = 0;
      for (int j = 0; j < k; j++) {
        Table t = catalog.loadTable(TableIdentifier.of(ns, name(j)));
        if (t.currentSnapshot() == null) {
          good++;
        }
      }
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("k", k);
      m.put("namespace", ns.toString());
      m.put("tables", good);
      m.put("seconds", round((System.nanoTime() - t0) / 1e9));
      m.put("ok", good == k);
      return m;
    }
  }

  static Map<String, Object> run(Map<String, String> a) throws Exception {
    int k = intArg(a, "k");
    int warmup = intArg(a, "warmup");
    int commits = intArg(a, "commits");
    String nsName = req(a, "namespace");
    Namespace ns = Namespace.of(nsName);
    Path out = Path.of(req(a, "out"));
    Probe probe = a.containsKey("probe") ? new Probe(a) : null;
    Counters counters = a.containsKey("counters") ? new Counters(a.get("counters")) : null;
    int threads = a.containsKey("stage-threads") ? intArg(a, "stage-threads") : 32;

    int failed = 0;
    int warmupFailed = 0;
    try (RESTCatalog catalog = catalog(a);
        BufferedWriter w =
            Files.newBufferedWriter(
                out, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
      List<TableIdentifier> ids = new ArrayList<>(k);
      List<Table> tables = new ArrayList<>(k);
      for (int j = 0; j < k; j++) {
        TableIdentifier id = TableIdentifier.of(ns, name(j));
        ids.add(id);
        tables.add(catalog.loadTable(id));
      }
      // the pool exists before the clock: P's client stages its tables at once, its best case
      ExecutorService pool = Executors.newFixedThreadPool(threads);

      for (int i = 0; i < warmup + commits; i++) {
        boolean isWarmup = i < warmup;
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("event", "commit");
        line.put("system", "P");
        line.put("k", k);
        line.put("namespace", nsName);
        line.put("index", i);
        line.put("warmup", isWarmup);

        // files built before the clock: the engine already holds its files' statistics
        List<DataFile> files = new ArrayList<>(k);
        for (Table t : tables) {
          files.add(file(t, i));
        }

        double[] pg0 = probe == null ? null : probe.read();
        Map<String, Long> net0 = counters == null ? null : counters.read();
        long[] s3a = S3Counter.snapshot();

        boolean ok = true;
        String error = null;
        Double stageMs = null;
        Double requestMs = null;
        long start = System.nanoTime();
        long staged = -1;
        try {
          List<TableCommit> tcs = new ArrayList<>(k);
          List<Future<Transaction>> staging = new ArrayList<>(k);
          for (int j = 0; j < k; j++) {
            Table t = tables.get(j);
            DataFile f = files.get(j);
            staging.add(
                pool.submit(
                    () -> {
                      Transaction tx = t.newTransaction();
                      tx.newFastAppend().appendFile(f).commit();
                      return tx;
                    }));
          }
          List<Transaction> txs = new ArrayList<>(k);
          for (Future<Transaction> f : staging) {
            try {
              txs.add(f.get());
            } catch (java.util.concurrent.ExecutionException e) {
              // the commit's own error, not the pool's wrapper
              throw e.getCause() instanceof Exception c ? c : e;
            }
          }
          staged = System.nanoTime();
          for (int j = 0; j < k; j++) {
            BaseTransaction tx = (BaseTransaction) txs.get(j);
            tcs.add(TableCommit.create(ids.get(j), tx.startMetadata(), tx.currentMetadata()));
          }
          catalog.commitTransaction(tcs);
        } catch (Exception e) {
          ok = false;
          error = describe(e);
        }
        long end = System.nanoTime();

        long[] s3b = S3Counter.snapshot();
        Map<String, Long> net1 = counters == null ? null : counters.read();
        double[] pg1 = probe == null ? null : probe.read();

        double totalMs = (end - start) / 1e6;
        if (staged > 0) {
          stageMs = round((staged - start) / 1e6);
          requestMs = round((end - staged) / 1e6);
        }
        line.put("ok", ok);
        line.put("error", error);
        line.put("t_commit_ms", round(totalMs));
        line.put("t_stage_ms", stageMs);
        line.put("t_request_ms", requestMs);
        line.put("stage_threads", threads);
        line.put("seq", null);
        line.put("pg_calls", pg0 == null ? null : (long) (pg1[0] - pg0[0]));
        line.put("pg_exec_ms", pg0 == null ? null : round(pg1[1] - pg0[1]));
        line.put("s3", S3Counter.delta(s3a, s3b));
        line.put("server_net", net0 == null ? null : Counters.delta(net0, net1));
        w.write(JSON.writeValueAsString(line));
        w.newLine();
        w.flush();

        if (!ok) {
          if (isWarmup) {
            warmupFailed++;
          } else {
            failed++;
          }
        }
        // the reload stays outside the clock; a failure here is an error of the harness, not of a commit
        List<Future<?>> reloads = new ArrayList<>(k);
        for (Table t : tables) {
          reloads.add(pool.submit(t::refresh));
        }
        for (Future<?> r : reloads) {
          r.get();
        }
      }
      pool.shutdown();

      Map<String, Object> end = new LinkedHashMap<>();
      end.put("event", "end");
      end.put("system", "P");
      end.put("k", k);
      end.put("commits", commits);
      end.put("failed", failed);
      end.put("warmup_failed", warmupFailed);
      end.put("ok", true);
      w.write(JSON.writeValueAsString(end));
      w.newLine();
      w.flush();
    } finally {
      if (probe != null) {
        probe.close();
      }
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("k", k);
    m.put("commits", commits);
    m.put("failed", failed);
    m.put("warmup_failed", warmupFailed);
    m.put("out", out.toString());
    m.put("ok", failed == 0 && warmupFailed == 0);
    return m;
  }

  static Map<String, Object> check(Map<String, String> a) throws Exception {
    int k = intArg(a, "k");
    long expected = Long.parseLong(req(a, "expected"));
    Namespace ns = Namespace.of(req(a, "namespace"));
    int wrong = 0;
    List<Map<String, Object>> examples = new ArrayList<>();
    try (RESTCatalog catalog = catalog(a)) {
      for (int j = 0; j < k; j++) {
        TableIdentifier id = TableIdentifier.of(ns, name(j));
        Long summary;
        long planned;
        try {
          Table t = catalog.loadTable(id);
          Snapshot s = t.currentSnapshot();
          summary =
              s == null
                  ? Long.valueOf(0)
                  : s.summary().containsKey("total-data-files")
                      ? Long.valueOf(s.summary().get("total-data-files"))
                      : null;
          planned = 0;
          if (s != null) {
            try (CloseableIterable<FileScanTask> tasks = t.newScan().planFiles()) {
              for (FileScanTask ignored : tasks) {
                planned++;
              }
            }
          }
        } catch (NoSuchTableException | NoSuchNamespaceException e) {
          summary = null;
          planned = -1;
        }
        if (summary == null || summary != expected || planned != expected) {
          wrong++;
          if (examples.size() < 5) {
            Map<String, Object> ex = new LinkedHashMap<>();
            ex.put("table", id.toString());
            ex.put("total_data_files", summary);
            ex.put("planned_files", planned);
            examples.add(ex);
          }
        }
      }
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("tables", k);
    m.put("expected", expected);
    m.put("wrong", wrong);
    m.put("examples", examples);
    m.put("same", wrong == 0);
    m.put("ok", wrong == 0);
    return m;
  }

  // ---- the catalog and the files ----

  static RESTCatalog catalog(Map<String, String> a) {
    Map<String, String> p = new HashMap<>();
    p.put(CatalogProperties.URI, req(a, "uri"));
    p.put(CatalogProperties.WAREHOUSE_LOCATION, req(a, "warehouse"));
    p.put("credential", req(a, "credential"));
    // enough connections for every staging thread, so the pool never waits on the HTTP client
    p.put("http-client.apache.max-connections", "128");
    p.put("scope", "PRINCIPAL_ROLE:ALL");
    // the values Iceberg 1.12.0 would infer, stated so it does not warn about inferring them
    p.put("rest.auth.type", "oauth2");
    p.put("oauth2-server-uri", req(a, "uri").replaceAll("/+$", "") + "/v1/oauth/tokens");
    p.put(CatalogProperties.FILE_IO_IMPL, CountingS3FileIO.class.getName());
    String endpoint = System.getenv("Q5_S3_ENDPOINT");
    if (endpoint != null && !endpoint.isBlank()) {
      p.put("s3.endpoint", endpoint);
      p.put("s3.path-style-access", "true");
    }
    String region = System.getenv("AWS_REGION");
    if (region != null && !region.isBlank()) {
      p.put("client.region", region);
    }
    RESTCatalog catalog = new RESTCatalog();
    catalog.initialize("polaris", p);
    return catalog;
  }

  static String name(int j) {
    return String.format("t_%04d", j);
  }

  static DataFile file(Table t, int i) {
    Schema s = t.schema();
    int id = s.findField("id").fieldId();
    int x = s.findField("x").fieldId();
    int y = s.findField("y").fieldId();
    int str = s.findField("s").fieldId();
    Map<Integer, Long> values = Map.of(id, ROWS, x, ROWS, y, ROWS, str, ROWS);
    Map<Integer, Long> nulls = Map.of(id, 0L, x, 0L, y, 0L, str, 0L);
    Map<Integer, Long> nans = Map.of(x, 0L);
    Map<Integer, ByteBuffer> lower =
        Map.of(
            id, bound(Types.LongType.get(), (long) i * ROWS),
            x, bound(Types.DoubleType.get(), 0.0d),
            y, bound(Types.LongType.get(), 0L),
            str, bound(Types.StringType.get(), "0000000000000000"));
    Map<Integer, ByteBuffer> upper =
        Map.of(
            id, bound(Types.LongType.get(), (long) (i + 1) * ROWS - 1),
            x, bound(Types.DoubleType.get(), 1.0d),
            y, bound(Types.LongType.get(), (1L << 20) - 1),
            str, bound(Types.StringType.get(), "ffffffffffffffff"));
    Metrics metrics = new Metrics(ROWS, null, values, nulls, nans, lower, upper);
    return DataFiles.builder(t.spec())
        .withPath(String.format("%s/data/part-%08d.parquet", t.location(), i))
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(BYTES)
        .withMetrics(metrics)
        .build();
  }

  static ByteBuffer bound(Type type, Object value) {
    return Conversions.toByteBuffer(type, value);
  }

  // ---- probes outside the clock ----

  /** The Polaris role's cumulative statement count and execution time in pg_stat_statements. */
  static final class Probe implements AutoCloseable {
    private final Connection conn;
    private final PreparedStatement stmt;

    Probe(Map<String, String> a) throws SQLException {
      String role = req(a, "role");
      Properties props = new Properties();
      String env = a.get("probe-password-env");
      if (env != null) {
        String pw = System.getenv(env);
        if (pw == null) {
          throw new IllegalArgumentException("environment variable " + env + " is not set");
        }
        props.setProperty("password", pw);
      }
      conn = DriverManager.getConnection(a.get("probe"), props);
      conn.setAutoCommit(true);
      stmt =
          conn.prepareStatement(
              "select coalesce(sum(calls),0)::float8, coalesce(sum(total_exec_time),0)::float8"
                  + " from pg_stat_statements where userid = (select oid from pg_roles where rolname = ?)");
      stmt.setString(1, role);
    }

    double[] read() throws SQLException {
      try (ResultSet rs = stmt.executeQuery()) {
        rs.next();
        return new double[] {rs.getDouble(1), rs.getDouble(2)};
      }
    }

    @Override
    public void close() throws SQLException {
      conn.close();
    }
  }

  /** The counters sidecar in Polaris's network namespace: cumulative TCP bytes to PostgreSQL and S3. */
  static final class Counters {
    static final String[] NAMES = {"pg_in", "pg_out", "s3_in", "s3_out"};
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final URI uri;

    Counters(String url) {
      this.uri = URI.create(url);
    }

    Map<String, Long> read() throws IOException, InterruptedException {
      HttpResponse<String> r =
          http.send(
              HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).GET().build(),
              HttpResponse.BodyHandlers.ofString());
      if (r.statusCode() != 200) {
        throw new IOException("counters answered HTTP " + r.statusCode());
      }
      JsonNode n = JSON.readTree(r.body());
      Map<String, Long> m = new LinkedHashMap<>();
      for (String name : NAMES) {
        m.put(name, n.path(name).asLong());
      }
      return m;
    }

    static Map<String, Long> delta(Map<String, Long> a, Map<String, Long> b) {
      Map<String, Long> m = new LinkedHashMap<>();
      for (String name : NAMES) {
        m.put(name, b.get(name) - a.get(name));
      }
      return m;
    }
  }

  // ---- plumbing ----

  static String describe(Throwable e) {
    String status = status(e);
    String msg = e.getClass().getName() + ": " + e.getMessage();
    return status == null ? msg : "HTTP " + status + " " + msg;
  }

  // Iceberg's ErrorHandlers turn each status into one exception class; the class gives the status back
  static String status(Throwable e) {
    if (e instanceof CommitFailedException) {
      return "409";
    } else if (e instanceof BadRequestException) {
      return "400";
    } else if (e instanceof NotAuthorizedException) {
      return "401";
    } else if (e instanceof ForbiddenException) {
      return "403";
    } else if (e instanceof NoSuchTableException || e instanceof NoSuchNamespaceException) {
      return "404";
    } else if (e instanceof ServiceUnavailableException) {
      return "503";
    } else if (e instanceof CommitStateUnknownException) {
      return "5xx";
    } else if (e instanceof ServiceFailureException) {
      return "500";
    } else if (e instanceof RESTException) {
      return "?";
    }
    return null;
  }

  static Map<String, String> parse(String[] argv) {
    Map<String, String> m = new HashMap<>();
    for (int i = 1; i < argv.length; i++) {
      if (!argv[i].startsWith("--") || i + 1 >= argv.length) {
        throw new IllegalArgumentException("bad argument " + argv[i]);
      }
      m.put(argv[i].substring(2), argv[++i]);
    }
    return m;
  }

  static String req(Map<String, String> a, String key) {
    String v = a.get(key);
    if (v == null) {
      throw new IllegalArgumentException("missing --" + key);
    }
    return v;
  }

  static int intArg(Map<String, String> a, String key) {
    return Integer.parseInt(req(a, key));
  }

  static double round(double v) {
    return Math.round(v * 1000.0) / 1000.0;
  }

  static void print(Map<String, Object> m) {
    try {
      System.out.println(JSON.writeValueAsString(m));
    } catch (IOException e) {
      System.out.println("{\"error\":\"cannot serialize answer\"}");
    }
  }
}
