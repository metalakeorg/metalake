package q5;

import java.util.Map;
import org.apache.iceberg.aws.s3.S3FileIO;

/**
 * The catalog's io-impl: S3FileIO whose requests S3Counter counts. Initialization fails loudly if the global
 * interceptor was not packaged, since every s3 count would silently read zero.
 */
public class CountingS3FileIO extends S3FileIO {
  @Override
  public void initialize(Map<String, String> props) {
    if (CountingS3FileIO.class
            .getClassLoader()
            .getResource("software/amazon/awssdk/global/handlers/execution.interceptors")
        == null) {
      throw new IllegalStateException("S3Counter is not registered as an AWS SDK global interceptor");
    }
    super.initialize(props);
  }
}
