package q6;

import java.util.LinkedHashMap;
import java.util.Map;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.interceptor.SdkExecutionAttribute;

/**
 * Counts every request this process sends to S3, retries included, by kind, with those before the first delete apart.
 * Registered as an AWS SDK global interceptor, so that it sees the clients S3A and S3FileIO build for themselves.
 */
public final class S3Counter implements ExecutionInterceptor {
  private static final String[] KINDS = {"list", "get", "head", "put", "delete", "other"};
  private static final int DELETE = 4;
  private static final long[] COUNTS = new long[KINDS.length];
  private static long firstDelete;
  private static long[] before;

  @Override
  public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
    String service = attributes.getAttribute(SdkExecutionAttribute.SERVICE_NAME);
    if (service != null && service.equalsIgnoreCase("S3")) {
      count(kind(String.valueOf(attributes.getAttribute(SdkExecutionAttribute.OPERATION_NAME))));
    }
  }

  /** By operation, not HTTP verb: DeleteObjects is a POST. */
  private static int kind(String operation) {
    if (operation.startsWith("List")) {
      return 0;
    } else if (operation.startsWith("Get")) {
      return 1;
    } else if (operation.startsWith("Head")) {
      return 2;
    } else if (operation.startsWith("Put") || operation.contains("Multipart") || operation.equals("UploadPart")) {
      return 3;
    } else if (operation.startsWith("Delete")) {
      return DELETE;
    }
    return 5;
  }

  private static synchronized void count(int kind) {
    if (kind == DELETE && before == null) {
      firstDelete = System.nanoTime();
      before = COUNTS.clone();
    }
    COUNTS[kind]++;
  }

  static synchronized void reset() {
    java.util.Arrays.fill(COUNTS, 0);
    before = null;
  }

  /** When the first delete was sent, by System.nanoTime(): null when nothing was deleted. */
  static synchronized Long firstDelete() {
    return before == null ? null : firstDelete;
  }

  static synchronized Map<String, Long> beforeFirstDelete() {
    return before == null ? null : named(before);
  }

  static synchronized Map<String, Long> all() {
    return named(COUNTS);
  }

  private static Map<String, Long> named(long[] counts) {
    Map<String, Long> m = new LinkedHashMap<>();
    for (int i = 0; i < KINDS.length; i++) {
      m.put(KINDS[i], counts[i]);
    }
    return m;
  }
}
