import com.linkedin.venice.client.store.AvroSpecificStoreClient;
import com.linkedin.venice.client.store.ClientConfig;
import com.linkedin.venice.client.store.ClientFactory;
import com.linkedin.venice.status.protocol.PushJobDetails;
import com.linkedin.venice.status.protocol.PushJobStatusRecordKey;


public class FetchPushJobDetails {
  public static void main(String[] args) throws Exception {
    String systemStore = "venice_system_store_push_job_details_store";
    ClientConfig<PushJobDetails> config =
        ClientConfig.defaultSpecificClientConfig(systemStore, PushJobDetails.class)
            .setVeniceURL("http://venice-router:7777");
    try (AvroSpecificStoreClient<PushJobStatusRecordKey, PushJobDetails> client =
        ClientFactory.getAndStartSpecificAvroClient(config)) {
      for (int i = 0; i + 1 < args.length; i += 2) {
        String store = args[i];
        int version = Integer.parseInt(args[i + 1]);
        PushJobDetails details = client.get(new PushJobStatusRecordKey(store, version)).get();
        System.out.println("PJD\t" + store + "\t" + version + "\t" + (details == null ? "null" : details));
      }
    }
  }
}
