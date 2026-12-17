package q6;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.HexFormat;
import java.util.TreeSet;

/** A table of the design and the names of its files: the same functions as q6-tool's names.rs. */
record Names(String system, String layout, long files, long seed, String root) {
  static final long PARTITIONS = 100;

  static Names of(String out, String system, String layout, long files, long seed) {
    return new Names(system, layout, files, seed, out + "/" + layout + "/" + files + "/" + system.toLowerCase());
  }

  boolean partitioned() {
    return layout.equals("partitioned");
  }

  /** File i, relative to the root. */
  String live(long i) {
    return path("live", i);
  }

  private String path(String kind, long i) {
    String hash = HexFormat.of().formatHex(digest("MD5").digest(utf8(seed + "/" + kind + "/" + i)));
    String data = system.equals("D") ? "" : "data/";
    return data + (partitioned() ? "p=" + i % PARTITIONS + "/" : "") + hash + ".parquet";
  }

  /** The SHA-256 of the names in order, one per line. */
  static String checksum(Collection<String> names) {
    MessageDigest h = digest("SHA-256");
    for (String name : new TreeSet<>(names)) {
      h.update(utf8(name));
      h.update((byte) '\n');
    }
    return HexFormat.of().formatHex(h.digest());
  }

  /** names.rs asserts the same two: the clients name one table alike, or none runs. */
  static void check() {
    Names n = of("s3://b/q6", "I", "partitioned", 1000, 1);
    if (!n.live(205).equals("data/p=5/ff24da1595fbe98cf9fe2d4bda792567.parquet") || !n.path("orphan/2", 0).equals("data/p=0/a465f70d19537ae10a80082e2d574fb4.parquet")) {
      throw new IllegalStateException("names differ from q6-tool's: " + n.live(205) + ", " + n.path("orphan/2", 0));
    }
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static MessageDigest digest(String algorithm) {
    try {
      return MessageDigest.getInstance(algorithm);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
