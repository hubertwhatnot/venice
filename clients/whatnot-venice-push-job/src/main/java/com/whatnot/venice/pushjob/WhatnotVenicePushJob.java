package com.whatnot.venice.pushjob;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.concat_ws;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.regexp_replace;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.when;

import com.amazonaws.services.secretsmanager.AWSSecretsManager;
import com.amazonaws.services.secretsmanager.AWSSecretsManagerClientBuilder;
import com.amazonaws.services.secretsmanager.model.Filter;
import com.amazonaws.services.secretsmanager.model.FilterNameStringType;
import com.amazonaws.services.secretsmanager.model.GetSecretValueRequest;
import com.amazonaws.services.secretsmanager.model.GetSecretValueResult;
import com.amazonaws.services.secretsmanager.model.ListSecretsRequest;
import com.amazonaws.services.secretsmanager.model.ListSecretsResult;
import com.amazonaws.services.secretsmanager.model.SecretListEntry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import com.linkedin.venice.compression.CompressionStrategy;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.SchemaResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.hadoop.VenicePushJob;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.avro.Schema;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.avro.SchemaConverters;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructType;


/**
 * Venice Push Job that reads data from Snowflake and pushes it to Venice.
 *
 * <p>Value schema modes:
 * <ul>
 *   <li><b>Simple</b> (default) — value schema is a record with a single {@code laser_simple_value} field.
 *       The --valueFields columns are JSON-stringified into that field. Compatible with existing Laser behavior.</li>
 *   <li><b>Complex</b> — value schema is a record with typed fields. Activated by passing --valueSchema.
 *       Each Snowflake column maps to a field in the schema.</li>
 * </ul>
 *
 * <p>Flow:
 * <ol>
 *   <li>Fetch Kafka and Snowflake credentials from AWS Secrets Manager</li>
 *   <li>Resolve value schema: use --valueSchema if provided, otherwise default to simple schema</li>
 *   <li>Read Snowflake table via Spark connector, write as Avro files on S3</li>
 *   <li>Run standard {@link VenicePushJob} pointing at the S3 Avro directory</li>
 * </ol>
 *
 * <p>Required args: --controllerUrl, --storeName, --sfTable, --keyField, --valueFields
 * <br>Optional args: --clusterName (default: venice-cluster0), --valueSchema (default: simple schema),
 * --limit (default: no limit)
 *
 * <p>Example (simple schema):
 * <pre>
 *   spark-submit --class com.whatnot.venice.pushjob.WhatnotVenicePushJob \
 *     whatnot-venice-push-job-all.jar \
 *     --controllerUrl http://controller-lb:5555 \
 *     --storeName my-store \
 *     --sfTable DBT.PRODUCTS.my_snowflake_table \
 *     --keyField key \
 *     --valueFields col1,col2,col3
 * </pre>
 *
 * <p>Example (complex schema):
 * <pre>
 *   spark-submit --class com.whatnot.venice.pushjob.WhatnotVenicePushJob \
 *     whatnot-venice-push-job-all.jar \
 *     --controllerUrl http://controller-lb:5555 \
 *     --storeName my-store \
 *     --sfTable DBT.PRODUCTS.my_snowflake_table \
 *     --keyField key \
 *     --valueFields col1,col2,col3 \
 *     --valueSchema '{"type":"record","name":"MyStore","namespace":"com.whatnot.venice","fields":[...]}'
 * </pre>
 */
public class WhatnotVenicePushJob {
  private static final Logger LOGGER = LogManager.getLogger(WhatnotVenicePushJob.class);

  private static final String AWS_REGION = "us-east-1";
  private static final String KAFKA_SECRET_NAME_PREFIX = "confluent/main_cluster/venice_sa_";
  private static final String SNOWFLAKE_SECRET_NAME = "snowflake/venice_vpj/private-key";

  private static final String DEFAULT_CLUSTER_NAME = "venice-cluster0";

  /** Default key schema used when auto-creating a store (matches the {@code key::varchar} cast in the SELECT query). */
  private static final String DEFAULT_KEY_SCHEMA = "\"string\"";

  /** Owner registered on stores auto-created by this job. */
  private static final String STORE_OWNER = "data-infrastructure";

  /** Default compression strategy applied to stores auto-created by this job. */
  private static final CompressionStrategy DEFAULT_COMPRESSION_STRATEGY = CompressionStrategy.GZIP;

  /** Default batch-get key limit applied to stores auto-created by this job (router default is 500). */
  private static final int DEFAULT_BATCH_GET_LIMIT = 10_000;

  /** Default storage quota applied to stores auto-created by this job (Venice default is 20 GiB). */
  private static final long DEFAULT_STORAGE_QUOTA_BYTES = 200L * (1L << 30);

  /** Default read quota applied to stores auto-created by this job (Venice default is 1800 CU = ~1800 single-get QPS). */
  private static final long DEFAULT_READ_QUOTA_CU = 500_000L;

  private static final int DEFAULT_PARTITION_COUNT = 3;

  /** Retry the VPJ run() if the controller kills the push (typically deploy-induced). */
  private static final long VPJ_RETRY_DEADLINE_MS = TimeUnit.MINUTES.toMillis(10);
  private static final long VPJ_RETRY_INITIAL_BACKOFF_MS = TimeUnit.SECONDS.toMillis(60);
  private static final long VPJ_RETRY_MAX_BACKOFF_MS = TimeUnit.MINUTES.toMillis(5);
  private static final long VPJ_RETRY_JITTER_MS = TimeUnit.SECONDS.toMillis(30);

  /** Reserved field name for the simple (JSON blob) schema mode. */
  static final String SIMPLE_VALUE_FIELD = "laser_simple_value";

  /**
   * Returns the default simple value schema: a record with a single nullable string field.
   * This is used when no --valueSchema is provided.
   */
  static String buildDefaultSimpleSchema(String storeName) {
    String safeName = storeName.replace("-", "_");
    return "{\"type\":\"record\",\"name\":\"" + safeName + "\"," + "\"namespace\":\"com.whatnot.venice\","
        + "\"fields\":[{\"name\":\"" + SIMPLE_VALUE_FIELD + "\","
        + "\"type\":[\"null\",\"string\"],\"default\":null}]}";
  }

  /**
   * Detects whether the value schema is in simple mode (single laser_simple_value field).
   */
  static boolean isSimpleSchema(Schema valueSchema) {
    return valueSchema.getType() == Schema.Type.RECORD && valueSchema.getFields().size() == 1
        && valueSchema.getFields().get(0).name().equals(SIMPLE_VALUE_FIELD);
  }

  // Snowflake connection defaults
  private static final String SF_URL = "whatnot-prod.snowflakecomputing.com";
  private static final String SF_USER = "VENICE_USER";
  private static final String SF_WAREHOUSE = "VENICE_WH";
  private static final String SF_ROLE = "VENICE_ROLE";

  public static void main(String[] args) {
    JobArgs jobArgs = parseArgs(args);

    LOGGER.info("Resolving Kafka credentials secret by prefix '{}'...", KAFKA_SECRET_NAME_PREFIX);
    String kafkaSecretName = resolveSecretNameByPrefix(KAFKA_SECRET_NAME_PREFIX);
    LOGGER.info("Resolved Kafka secret: {}", kafkaSecretName);
    String kafkaSecret = getSecret(kafkaSecretName);
    KafkaCredentials kafkaCreds = parseKafkaCredentials(kafkaSecret);
    LOGGER.info("Kafka credentials retrieved successfully");

    LOGGER.info("Fetching Snowflake private key from Secrets Manager...");
    String snowflakePrivateKey = getSecret(SNOWFLAKE_SECRET_NAME);
    String pemKey = formatPrivateKey(snowflakePrivateKey);

    // Resolve value schema: use --valueSchema if provided, otherwise default to simple schema
    String valueSchemaStr;
    if (jobArgs.valueSchema != null) {
      valueSchemaStr = jobArgs.valueSchema;
      LOGGER.info("Using provided value schema");
    } else {
      valueSchemaStr = buildDefaultSimpleSchema(jobArgs.storeName);
      LOGGER.info("No --valueSchema provided, using default simple schema");
    }

    ensureStoreExists(jobArgs, valueSchemaStr);

    // Fetch key schema from Venice controller
    LOGGER.info("Fetching key schema from Venice controller...");
    SchemaInfo schemaInfo = fetchKeySchema(jobArgs);
    LOGGER.info("Key schema:   {}", schemaInfo.keySchemaStr);
    LOGGER.info("Value schema: {}", valueSchemaStr);

    Schema valueSchema = new Schema.Parser().parse(valueSchemaStr);
    boolean simpleMode = isSimpleSchema(valueSchema);
    LOGGER.info(
        "Value schema mode: {} (simpleMode={})",
        simpleMode ? "SIMPLE (laser_simple_value)" : "COMPLEX (typed fields)",
        simpleMode);

    List<String> valueFields = Arrays.asList(jobArgs.valueFields.split(","));
    LOGGER.info("Value fields (from args): {}", valueFields);

    Schema combinedSchema = buildCombinedSchema(schemaInfo.keySchemaStr, valueSchemaStr);
    LOGGER.info("Combined Avro schema:\n{}", combinedSchema.toString(true));

    // Read from Snowflake via Spark connector
    SparkSession spark = SparkSession.builder().appName("Whatnot Venice Push Job").getOrCreate();

    String selectQuery = buildSelectQuery(
        jobArgs.sfDatabase,
        jobArgs.sfSchema,
        jobArgs.sfTable,
        jobArgs.keyField,
        valueFields,
        jobArgs.limit);
    LOGGER.info("Snowflake query:\n{}", selectQuery);

    Map<String, String> sfOptions = new HashMap<>();
    sfOptions.put("sfURL", SF_URL);
    sfOptions.put("sfUser", SF_USER);
    sfOptions.put("pem_private_key", pemKey);
    sfOptions.put("sfWarehouse", SF_WAREHOUSE);
    sfOptions.put("sfDatabase", jobArgs.sfDatabase);
    sfOptions.put("sfSchema", jobArgs.sfSchema);
    sfOptions.put("sfRole", SF_ROLE);
    sfOptions.put("JSON_INDENT", "0");

    Dataset<Row> rawDf =
        spark.read().format("net.snowflake.spark.snowflake").options(sfOptions).option("query", selectQuery).load();
    LOGGER.info("Snowflake data loaded. Columns: {}", Arrays.toString(rawDf.columns()));
    LOGGER.info("Snowflake DataFrame schema:\n{}", rawDf.schema().treeString());

    // Assemble value columns into JSON (skips nulls, same behavior as object_construct in SF).
    // Snowflake VARIANT/ARRAY/OBJECT columns all map to StringType in Spark but contain raw JSON.
    // We query INFORMATION_SCHEMA.COLUMNS to identify them, then splice their values in as-is
    // instead of passing them through to_json (which would quote-escape the JSON string, producing \n for newlines).
    String colList = valueFields.stream().map(f -> "'" + f.toUpperCase() + "'").collect(Collectors.joining(","));
    String typeQuery = "SELECT COLUMN_NAME, DATA_TYPE FROM " + jobArgs.sfDatabase + ".INFORMATION_SCHEMA.COLUMNS"
        + " WHERE TABLE_SCHEMA = '" + jobArgs.sfSchema + "' AND TABLE_NAME = '" + jobArgs.sfTable.toUpperCase() + "'"
        + " AND COLUMN_NAME IN (" + colList + ")" + " AND DATA_TYPE IN ('VARIANT', 'ARRAY', 'OBJECT')";
    LOGGER.info("Querying SF column types:\n{}", typeQuery);

    Set<String> variantCols = new HashSet<>();
    Row[] typeRows = (Row[]) spark.read()
        .format("net.snowflake.spark.snowflake")
        .options(sfOptions)
        .option("query", typeQuery)
        .load()
        .collect();
    for (Row row: typeRows) {
      variantCols.add(row.getString(0).toLowerCase());
    }
    LOGGER.info("Variant columns detected: {}", variantCols);

    // Split value fields into simple (to_json handles them) and variant (raw JSON, spliced in as-is)
    List<String> simpleCols = new ArrayList<>();
    List<String> variantFields = new ArrayList<>();
    for (String field: valueFields) {
      if (variantCols.contains(field)) {
        variantFields.add(field);
      } else {
        simpleCols.add(field);
      }
    }

    // Build JSON for simple columns via to_json, then splice in variant columns as raw JSON.
    // concat_ws naturally skips null parts, giving us null-omission for free.
    Map<String, String> jsonOptions = new HashMap<>();
    jsonOptions.put("timestampFormat", "yyyy-MM-dd HH:mm:ss.SSS");

    List<Column> jsonParts = new ArrayList<>();

    // Simple columns: to_json(struct(...)) → {"a":1,"b":"x"}, strip outer {} to get inner part
    if (!simpleCols.isEmpty()) {
      Column[] simpleArr = simpleCols.stream().map(functions::col).toArray(Column[]::new);
      Column simpleJson = to_json(struct(simpleArr), jsonOptions);
      Column simpleInner = regexp_replace(simpleJson, "^\\{|\\}$", "");
      // Make empty string null so concat_ws skips it when all simple cols are null
      jsonParts.add(when(simpleInner.equalTo(lit("")), lit(null)).otherwise(simpleInner));
    }

    // Variant columns: embed raw JSON value, skip if null
    for (String field: variantFields) {
      Column raw = when(col(field).isNotNull(), concat(lit("\"" + field + "\":"), col(field)));
      jsonParts.add(raw);
    }

    Column jsonValue = concat(lit("{"), concat_ws(",", jsonParts.toArray(new Column[0])), lit("}"));

    Dataset<Row> df;
    if (simpleMode) {
      // Value side: a record with a single laser_simple_value field holding the JSON string verbatim.
      df = rawDf
          .select(
              struct(col("KEY").alias("key"), struct(jsonValue.alias(SIMPLE_VALUE_FIELD)).alias("value")).alias("row"))
          .select("row.*");
    } else {
      // Value side: parse the assembled JSON into a typed struct matching the value schema.
      StructType valueSparkSchema = (StructType) SchemaConverters.toSqlType(valueSchema).dataType();
      LOGGER.info("Spark value schema (complex mode):\n{}", valueSparkSchema.treeString());
      df = rawDf
          .select(struct(col("KEY").alias("key"), from_json(jsonValue, valueSparkSchema).alias("value")).alias("row"))
          .select("row.*");
    }

    // Write Avro files to S3
    String runId = UUID.randomUUID().toString();
    String avroOutputPath = jobArgs.s3BasePath + "avro/" + jobArgs.sfTable + "/" + runId + "/";

    LOGGER.info("Writing Avro to {}", avroOutputPath);
    df.write().format("avro").option("avroSchema", combinedSchema.toString()).save(avroOutputPath);
    LOGGER.info("Avro files written to: {}", avroOutputPath);

    // Push Avro files to Venice via Kafka, retrying transient controller kills
    // (e.g., during a chart rollout that briefly trips OfflinePushMonitor).
    Properties vpjProps = buildVpjProperties(jobArgs, kafkaCreds, avroOutputPath);
    long deadline = System.currentTimeMillis() + VPJ_RETRY_DEADLINE_MS;
    long backoffMs = VPJ_RETRY_INITIAL_BACKOFF_MS;
    int attempt = 0;
    while (true) {
      attempt++;
      LOGGER.info("VPJ attempt {} for store: {}", attempt, jobArgs.storeName);
      try (VenicePushJob vpj = new VenicePushJob("Whatnot Venice Push Job: " + jobArgs.storeName, vpjProps)) {
        vpj.run();
        LOGGER.info("Push job completed successfully on attempt {}", attempt);
        return;
      } catch (VeniceException e) {
        String msg = e.getMessage() == null ? "" : e.getMessage();
        boolean killedByController = msg.contains("cancelled job group") || msg.contains("killed by the controller");
        long remainingMs = deadline - System.currentTimeMillis();
        long waitMs = backoffMs + ThreadLocalRandom.current().nextLong(0, VPJ_RETRY_JITTER_MS);
        if (!killedByController || remainingMs <= waitMs) {
          throw e;
        }
        LOGGER.warn(
            "VPJ attempt {} killed by controller (likely deploy-induced). " + "Retrying after {}s. Cause: {}",
            attempt,
            waitMs / 1000,
            e.getMessage());
        try {
          Thread.sleep(waitMs);
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new VeniceException("Interrupted while waiting to retry VPJ", ie);
        }
        backoffMs = Math.min(backoffMs * 2, VPJ_RETRY_MAX_BACKOFF_MS);
      }
    }
  }

  /**
   * Builds a plain SELECT query that fetches raw columns from Snowflake.
   * No JSON assembly in Snowflake -- just columnar data transfer.
   * JSON assembly happens in Spark via to_json(struct(...)).
   */
  static String buildSelectQuery(
      String sfDatabase,
      String sfSchema,
      String sfTable,
      String keyField,
      List<String> valueFields,
      int limit) {
    StringBuilder sb = new StringBuilder();
    sb.append("SELECT ").append(keyField).append("::varchar AS KEY");
    for (String field: valueFields) {
      sb.append(", ").append(field);
    }
    sb.append("\nFROM ").append(sfDatabase).append(".").append(sfSchema).append(".").append(sfTable);
    if (limit > 0) {
      sb.append("\nLIMIT ").append(limit);
    }
    return sb.toString();
  }

  /**
   * Verifies the store exists. If it doesn't and {@code --createStoreIfNotExists} is set, creates it
   * with a default {@code "string"} key schema, the resolved value schema, and Whatnot defaults
   * for compression strategy and batch-get limit. Otherwise lets the subsequent key-schema fetch
   * surface the error.
   */
  private static void ensureStoreExists(JobArgs jobArgs, String valueSchemaStr) {
    try (ControllerClient client = new ControllerClient(jobArgs.clusterName, jobArgs.controllerUrl)) {
      StoreResponse storeResp = client.getStore(jobArgs.storeName);
      if (!storeResp.isError()) {
        LOGGER.info("Store '{}' exists; proceeding with push", jobArgs.storeName);
        return;
      }
      if (!jobArgs.createStoreIfNotExists) {
        LOGGER.info("Store '{}' not found (controller said: {})", jobArgs.storeName, storeResp.getError());
        return;
      }
      UpdateStoreQueryParams params = new UpdateStoreQueryParams().setCompressionStrategy(DEFAULT_COMPRESSION_STRATEGY)
          .setBatchGetLimit(DEFAULT_BATCH_GET_LIMIT)
          .setStorageQuotaInByte(DEFAULT_STORAGE_QUOTA_BYTES)
          .setReadQuotaInCU(DEFAULT_READ_QUOTA_CU)
          .setPartitionCount(DEFAULT_PARTITION_COUNT);
      LOGGER.info(
          "Store '{}' not found; creating with owner='{}', keySchema={}, valueSchema={}, compression={}, batchGetLimit={}, storageQuota={}, readQuota={}, partitionCount={}",
          jobArgs.storeName,
          STORE_OWNER,
          DEFAULT_KEY_SCHEMA,
          valueSchemaStr,
          DEFAULT_COMPRESSION_STRATEGY,
          DEFAULT_BATCH_GET_LIMIT,
          DEFAULT_STORAGE_QUOTA_BYTES,
          DEFAULT_READ_QUOTA_CU,
          DEFAULT_PARTITION_COUNT);
      ControllerResponse createResp = client
          .createNewStoreWithParameters(jobArgs.storeName, STORE_OWNER, DEFAULT_KEY_SCHEMA, valueSchemaStr, params);
      if (createResp.isError()) {
        throw new RuntimeException("Failed to create store '" + jobArgs.storeName + "': " + createResp.getError());
      }
      LOGGER.info("Store '{}' created", jobArgs.storeName);
    }
  }

  /**
   * Fetches the key schema from the Venice controller.
   * Value schema is resolved separately (from --valueSchema arg or default).
   */
  private static SchemaInfo fetchKeySchema(JobArgs jobArgs) {
    try (ControllerClient client = new ControllerClient(jobArgs.clusterName, jobArgs.controllerUrl)) {
      SchemaResponse keyResp = client.getKeySchema(jobArgs.storeName);
      if (keyResp.isError()) {
        throw new RuntimeException("Failed to get key schema: " + keyResp.getError());
      }
      return new SchemaInfo(keyResp.getSchemaStr());
    }
  }

  /**
   * Builds a combined Avro schema with key + value fields, suitable for VPJ input.
   * VPJ reads input Avro files and matches fields against the store's key/value schemas.
   */
  static Schema buildCombinedSchema(String keySchemaStr, String valueSchemaStr) {
    Schema keySchema = new Schema.Parser().parse(keySchemaStr);
    Schema valueSchema = new Schema.Parser().parse(valueSchemaStr);

    List<Schema.Field> fields = new ArrayList<>();
    fields.add(AvroCompatibilityHelper.createSchemaField("key", keySchema, "", null));
    fields.add(AvroCompatibilityHelper.createSchemaField("value", valueSchema, "", null));

    Schema combined = Schema.createRecord("VeniceInput", null, "com.whatnot.venice", false);
    combined.setFields(fields);
    return combined;
  }

  private static Properties buildVpjProperties(JobArgs jobArgs, KafkaCredentials kafkaCreds, String avroPath) {
    Properties props = new Properties();

    // Venice controller
    props.put("venice.discover.urls", jobArgs.controllerUrl);
    props.put("venice.store.name", jobArgs.storeName);
    props.put("venice.cluster.name", jobArgs.clusterName);

    // Input from Avro files on S3
    props.put("input.path", avroPath);
    props.put("spark.native.input.format.enabled", "true");

    // Use Spark-based data writer instead of MapReduce (required for EMR Serverless — no YARN)
    props.put("data.writer.compute.job.class", "com.linkedin.venice.spark.datawriter.jobs.DataWriterSparkJob");

    // Kafka SASL credentials (injected at runtime, never on disk)
    props.put("kafka.security.protocol", "SASL_SSL");
    props.put("kafka.sasl.mechanism", "PLAIN");
    props.put(
        "kafka.sasl.jaas.config",
        "org.apache.kafka.common.security.plain.PlainLoginModule required " + "username=\"" + kafkaCreds.username
            + "\" " + "password=\"" + kafkaCreds.password + "\";");

    // VPJ operational settings
    props.put("controller.request.retry.attempts", "5");
    props.put("venice.writer.close.timeout.ms", "500");
    props.put("pubsub.producer.use.high.throughput.defaults", "true");
    props.put("push.job.status.upload.enable", "false");
    props.put("poll.job.status.interval.ms", "1000");
    if (jobArgs.allowDuplicateKey) {
      props.put("allow.duplicate.key", "true");
    }

    return props;
  }

  static JobArgs parseArgs(String[] args) {
    Map<String, String> argMap = new HashMap<>();
    for (int i = 0; i < args.length - 1; i += 2) {
      argMap.put(args[i], args[i + 1]);
    }
    String sfTableFqn = argMap.get("--sfTable");
    String sfDatabase = null;
    String sfSchema = null;
    String sfTable = null;
    if (sfTableFqn != null) {
      String[] parts = sfTableFqn.split("\\.");
      if (parts.length != 3) {
        throw new IllegalArgumentException(
            "--sfTable must be fully qualified as <database>.<schema>.<table>, got: " + sfTableFqn);
      }
      sfDatabase = parts[0];
      sfSchema = parts[1];
      sfTable = parts[2];
    }
    return new JobArgs(
        argMap.get("--controllerUrl"),
        argMap.getOrDefault("--clusterName", DEFAULT_CLUSTER_NAME),
        argMap.get("--storeName"),
        argMap.getOrDefault("--valueSchema", null),
        sfDatabase,
        sfSchema,
        sfTable,
        argMap.get("--keyField"),
        argMap.get("--valueFields"),
        argMap.get("--s3BasePath"),
        Integer.parseInt(argMap.getOrDefault("--limit", "-1")),
        Boolean.parseBoolean(argMap.getOrDefault("--allowDuplicateKey", "false")),
        Boolean.parseBoolean(argMap.getOrDefault("--createStoreIfNotExists", "false")));
  }

  private static String getSecret(String secretName) {
    AWSSecretsManager client = AWSSecretsManagerClientBuilder.standard().withRegion(AWS_REGION).build();
    GetSecretValueResult result = client.getSecretValue(new GetSecretValueRequest().withSecretId(secretName));
    return result.getSecretString();
  }

  private static String resolveSecretNameByPrefix(String prefix) {
    AWSSecretsManager client = AWSSecretsManagerClientBuilder.standard().withRegion(AWS_REGION).build();
    ListSecretsRequest request =
        new ListSecretsRequest().withFilters(new Filter().withKey(FilterNameStringType.Name).withValues(prefix));
    List<String> matches = new ArrayList<>();
    String nextToken = null;
    do {
      ListSecretsResult result = client.listSecrets(request.withNextToken(nextToken));
      for (SecretListEntry entry: result.getSecretList()) {
        if (entry.getName().startsWith(prefix)) {
          matches.add(entry.getName());
        }
      }
      nextToken = result.getNextToken();
    } while (nextToken != null);

    if (matches.size() != 1) {
      throw new RuntimeException(
          "Expected exactly one Secrets Manager secret with prefix '" + prefix + "', found " + matches.size() + ": "
              + matches);
    }
    return matches.get(0);
  }

  private static KafkaCredentials parseKafkaCredentials(String secretJson) {
    try {
      JsonNode node = new ObjectMapper().readTree(secretJson);
      return new KafkaCredentials(node.get("api_key").asText(), node.get("api_secret").asText());
    } catch (Exception e) {
      throw new RuntimeException("Failed to parse Kafka credentials JSON", e);
    }
  }

  private static String formatPrivateKey(String pemKey) {
    return pemKey.replace("-----BEGIN PRIVATE KEY-----", "")
        .replace("-----END PRIVATE KEY-----", "")
        .replace("\n", "")
        .replace("\r", "")
        .trim();
  }

  static class SchemaInfo {
    final String keySchemaStr;

    SchemaInfo(String keySchemaStr) {
      this.keySchemaStr = keySchemaStr;
    }
  }

  static class JobArgs {
    private static final String USAGE = "Usage: --controllerUrl <url> --storeName <store> "
        + "--sfTable <database>.<schema>.<table> " + "--keyField <field> --valueFields <f1,f2,...> "
        + "[--clusterName <cluster>] [--valueSchema <json>] " + "[--s3BasePath <s3://bucket/>] [--limit <n>] "
        + "[--allowDuplicateKey <true|false>] [--createStoreIfNotExists <true|false>]";

    final String controllerUrl;
    final String clusterName;
    final String storeName;
    final String valueSchema; // null = use default simple schema
    final String sfDatabase;
    final String sfSchema;
    final String sfTable;
    final String keyField;
    final String valueFields;
    final String s3BasePath;
    final int limit; // -1 = no limit
    final boolean allowDuplicateKey;
    final boolean createStoreIfNotExists;

    JobArgs(
        String controllerUrl,
        String clusterName,
        String storeName,
        String valueSchema,
        String sfDatabase,
        String sfSchema,
        String sfTable,
        String keyField,
        String valueFields,
        String s3BasePath,
        int limit,
        boolean allowDuplicateKey,
        boolean createStoreIfNotExists) {
      if (controllerUrl == null || storeName == null || sfTable == null || keyField == null || valueFields == null
          || s3BasePath == null) {
        throw new IllegalArgumentException("Missing required arguments. " + USAGE);
      }
      this.controllerUrl = controllerUrl;
      this.clusterName = clusterName;
      this.storeName = storeName;
      this.valueSchema = valueSchema;
      this.sfDatabase = sfDatabase;
      this.sfSchema = sfSchema;
      this.sfTable = sfTable;
      this.keyField = keyField;
      this.valueFields = valueFields;
      this.s3BasePath = s3BasePath.endsWith("/") ? s3BasePath : s3BasePath + "/";
      this.limit = limit;
      this.allowDuplicateKey = allowDuplicateKey;
      this.createStoreIfNotExists = createStoreIfNotExists;
    }
  }

  static class KafkaCredentials {
    final String username;
    final String password;

    KafkaCredentials(String username, String password) {
      this.username = username;
      this.password = password;
    }
  }
}
