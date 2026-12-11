package q5;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.interceptor.SdkExecutionAttribute;

/**
 * Counts every HTTP request the client's S3 clients send, retries included, by kind. Registered as an AWS SDK
 * global interceptor so it sees the clients S3FileIO builds for itself.
 */
public final class S3Counter implements ExecutionInterceptor {
  static final AtomicLong PUT = new AtomicLong();
  static final AtomicLong GET = new AtomicLong();
  static final AtomicLong HEAD = new AtomicLong();
  static final AtomicLong LIST = new AtomicLong();
  static final AtomicLong DELETE = new AtomicLong();
  static final AtomicLong OTHER = new AtomicLong();

  @Override
  public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
    String service = attributes.getAttribute(SdkExecutionAttribute.SERVICE_NAME);
    if (service == null || !service.equalsIgnoreCase("S3")) {
      return;
    }
    String op = String.valueOf(attributes.getAttribute(SdkExecutionAttribute.OPERATION_NAME));
    // classified by operation, not HTTP verb: a batch DeleteObjects is a POST
    if (op.startsWith("List")) {
      LIST.incrementAndGet();
    } else if (op.startsWith("Delete")) {
      DELETE.incrementAndGet();
    } else if (op.equals("HeadObject") || op.equals("HeadBucket")) {
      HEAD.incrementAndGet();
    } else if (op.startsWith("Get")) {
      GET.incrementAndGet();
    } else if (op.startsWith("Put")
        || op.equals("CreateMultipartUpload")
        || op.equals("UploadPart")
        || op.equals("CompleteMultipartUpload")
        || op.equals("CopyObject")) {
      PUT.incrementAndGet();
    } else {
      OTHER.incrementAndGet();
    }
  }

  static long[] snapshot() {
    return new long[] {PUT.get(), GET.get(), HEAD.get(), LIST.get(), DELETE.get(), OTHER.get()};
  }

  static Map<String, Long> delta(long[] before, long[] after) {
    Map<String, Long> m = new LinkedHashMap<>();
    m.put("put", after[0] - before[0]);
    m.put("get", after[1] - before[1]);
    m.put("head", after[2] - before[2]);
    m.put("list", after[3] - before[3]);
    m.put("delete", after[4] - before[4]);
    if (after[5] != before[5]) {
      m.put("other", after[5] - before[5]);
    }
    return m;
  }
}
