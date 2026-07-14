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
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.avroutil1.compatibility.AvroCompatibilityHelper;
import com.linkedin.venice.compression.CompressionStrategy;
import com.linkedin.venice.controllerapi.ControllerClient;
import com.linkedin.venice.controllerapi.ControllerResponse;
import com.linkedin.venice.controllerapi.SchemaResponse;
import com.linkedin.venice.controllerapi.StoreResponse;
import com.linkedin.venice.controllerapi.UpdateStoreQueryParams;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.hadoop.VenicePushJob;
import com.linkedin.venice.meta.HybridStoreConfigImpl;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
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
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;


/**
 * Venice Push Job that reads data from Snowflake and pushes it to Venice.
 *
 * <p>Value schema modes:
 * <ul>
 *   <li><b>Simple</b> (default) — value schema is a record with a single {@code __laser_reserved_field} field.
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
 * <p>Required args: --controllerUrl, --storeName, --sfTable, --entityName, --valueFields, --s3BasePath,
 * --entityType. Plus --keyField for KEY_VALUE / KEY_VALUE_RANGE (not allowed for ONE_KEY), and --sortKey
 * for KEY_VALUE_RANGE.
 * <br>Optional args: --clusterName (default: venice-cluster0), --valueSchema (default: simple schema),
 * --limit (default: no limit), --writeMetadata (default: true), --allowDuplicateKey,
 * --createStoreIfNotExists
 *
 * <p>Example (simple schema):
 * <pre>
 *   spark-submit --class com.whatnot.venice.pushjob.WhatnotVenicePushJob \
 *     whatnot-venice-push-job-all.jar \
 *     --controllerUrl http://controller-lb:5555 \
 *     --storeName my-store \
 *     --sfTable DBT.PRODUCTS.my_snowflake_table \
 *     --entityName my_entity \
 *     --keyField key \
 *     --valueFields col1,col2,col3 \
 *     --s3BasePath s3://my-bucket/avro \
 *     --entityType KEY_VALUE
 * </pre>
 *
 * <p>Example (complex schema):
 * <pre>
 *   spark-submit --class com.whatnot.venice.pushjob.WhatnotVenicePushJob \
 *     whatnot-venice-push-job-all.jar \
 *     --controllerUrl http://controller-lb:5555 \
 *     --storeName my-store \
 *     --sfTable DBT.PRODUCTS.my_snowflake_table \
 *     --entityName my_entity \
 *     --keyField key \
 *     --valueFields col1,col2,col3 \
 *     --s3BasePath s3://my-bucket/avro \
 *     --entityType KEY_VALUE \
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

  // RT rewind window: how far back in time does a new server/version read from the RT topic
  private static final long ONE_KEY_HYBRID_REWIND_SECONDS = TimeUnit.DAYS.toSeconds(7);

  // Readiness lag threshold: maximum lag before a replica is considered live
  private static final long ONE_KEY_HYBRID_OFFSET_LAG_THRESHOLD =
      HybridStoreConfigImpl.DEFAULT_HYBRID_OFFSET_LAG_THRESHOLD;

  /** Store version when no version has ever been pushed (Venice versions are 1-based). */
  private static final int NO_CURRENT_VERSION = 0;

  /** Retry the VPJ run() if the controller kills the push (typically deploy-induced). */
  private static final int VPJ_MAX_ATTEMPTS = 3;
  private static final long VPJ_RETRY_INITIAL_BACKOFF_MS = TimeUnit.MINUTES.toMillis(2);
  private static final long VPJ_RETRY_MAX_BACKOFF_MS = TimeUnit.MINUTES.toMillis(5);
  private static final long VPJ_RETRY_JITTER_MS = TimeUnit.SECONDS.toMillis(60);

  /**
   * from_json parse options: FAILFAST makes an unconvertible field (e.g. fractional number where
   * the schema says long) fail the task at parse time with the offending record, instead of
   * PERMISSIVE's silent null that only fails later at the Avro writer.
   */
  private static final Map<String, String> FROM_JSON_OPTIONS = Collections.singletonMap("mode", "FAILFAST");

  /** Reserved field name for the simple (JSON blob) schema mode. */
  static final String SIMPLE_VALUE_FIELD = "__laser_reserved_field";

  /**
   * Reserved Venice key under which the single store-level metadata row is written.
   * Applies in every mode (simple, complex, range).
   */
  static final String METADATA_KEY = "__laser_metadata__";

  /** Schema version of the metadata JSON blob (bump if metadata changes shape) */
  static final int METADATA_SCHEMA_VERSION = 1;

  /** Entity type for --entityType. The arg string maps directly to the enum name. */
  enum EntityType {
    KEY_VALUE, KEY_VALUE_RANGE, ONE_KEY;

    /** Resolve the required --entityType arg. */
    static EntityType fromArg(String value) {
      if (value == null) {
        throw new IllegalArgumentException("--entityType is required (one of " + Arrays.toString(values()) + ")");
      }
      try {
        return valueOf(value);
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            "--entityType must be one of " + Arrays.toString(values()) + ", got: " + value);
      }
    }
  }

  /**
   * Fixed Avro value schema for KEY_VALUE_RANGE entities. Three kinds of rows share this schema:
   * <ul>
   *   <li><b>Data row</b> (key = {@code "<source>#<yyyy-MM-dd>"}): {@code items} populated,
   *       {@code available_dates} and {@code __laser_reserved_field} null.</li>
   *   <li><b>Manifest row</b> (key = bare {@code "<source>"}): {@code available_dates} populated,
   *       {@code items} and {@code __laser_reserved_field} null. Used by the client to enumerate days
   *       that exist for a key when the requested range is too wide to fan out blindly.</li>
   *   <li><b>Metadata row</b> (key = {@link #METADATA_KEY}): {@code __laser_reserved_field} holds
   *       the store-level push metadata JSON; {@code items} and {@code available_dates} null.</li>
   * </ul>
   * sort_key is long seconds since epoch (UTC). available_dates is a map of "yyyy-MM-dd" date ->
   * item_count: the key set tells the client which "<key>#<date>" data rows exist, and the value is
   * the (approximate) number of items in that day's bucket for fan-out sizing. A map (vs an array of
   * records) keys on the date, so RT/hybrid partial updates can upsert a single day without
   * duplicating it.
   */
  static final String RANGE_ENTITY_VALUE_SCHEMA =
      "{\"type\":\"record\",\"name\":\"RangeValue\"," + "\"namespace\":\"com.whatnot.venice\",\"fields\":["
          + "{\"name\":\"items\",\"type\":[\"null\",{\"type\":\"array\",\"items\":{\"type\":\"record\","
          + "\"name\":\"RangeItem\",\"fields\":["
          + "{\"name\":\"sort_key\",\"type\":\"long\"},{\"name\":\"fields\",\"type\":\"string\"}]}}],\"default\":null},"
          + "{\"name\":\"available_dates\",\"type\":[\"null\",{\"type\":\"map\",\"values\":\"int\"}],"
          + "\"default\":null}," + "{\"name\":\"" + SIMPLE_VALUE_FIELD
          + "\",\"type\":[\"null\",\"string\"],\"default\":null}]}";

  /** Timestamp rendering for JSON value fields. Shared by the simple-schema and range paths so
   * timestamps look identical across store types. Paired with spark.sql.session.timeZone=UTC. */
  static final String JSON_TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss.SSS";

  /** Intermediate column holding the per-row assembled `fields` JSON in range mode. */
  static final String RANGE_FIELDS_COL = "__range_fields_json";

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
   * Detects whether the value schema is in simple mode (single __laser_reserved_field field).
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

    LOGGER.info("Entity type: {}", jobArgs.entityType);

    // Resolve value schema:
    // - KEY_VALUE_RANGE → fixed RangeEntityValue schema (per-entity fields live in JSON "fields")
    // - --valueSchema → user-supplied
    // - default → simple (single __laser_reserved_field JSON-blob field)
    String valueSchemaStr;
    if (jobArgs.entityType == EntityType.KEY_VALUE_RANGE) {
      valueSchemaStr = RANGE_ENTITY_VALUE_SCHEMA;
      LOGGER.info("Using fixed RangeEntityValue schema");
    } else if (jobArgs.valueSchema != null) {
      valueSchemaStr = jobArgs.valueSchema;
      LOGGER.info("Using provided value schema");
    } else {
      valueSchemaStr = buildDefaultSimpleSchema(jobArgs.storeName);
      LOGGER.info("No --valueSchema provided, using default simple schema");
    }

    Schema valueSchema = new Schema.Parser().parse(valueSchemaStr);
    boolean simpleMode = isSimpleSchema(valueSchema);

    // Complex stores carry the metadata blob in their guaranteed nullable __laser_reserved_field field,
    // so we never modify (or re-register) the user's value schema. Fail loudly if it's somehow
    // absent rather than silently dropping the metadata (from_json would ignore an unknown field).
    if (jobArgs.writeMetadata && jobArgs.entityType != EntityType.KEY_VALUE_RANGE && !simpleMode
        && valueSchema.getField(SIMPLE_VALUE_FIELD) == null) {
      throw new VeniceException(
          "Complex value schema must contain a nullable '" + SIMPLE_VALUE_FIELD
              + "' field to carry store metadata; add it or disable --writeMetadata");
    }

    // Only look up the store here — creation is deferred until after the Avro write below has
    // proven the data against the value schema. Value schemas are append-only in Venice (they can
    // be superseded but never replaced), so registering one before the data validates risks
    // permanently poisoning a new store's schema history when the data turns out to mismatch.
    StoreResponse storeResp = fetchStore(jobArgs);
    boolean storeExists = !storeResp.isError();
    if (!storeExists && !jobArgs.createStoreIfNotExists) {
      throw new VeniceException(
          "Store '" + jobArgs.storeName + "' not found (controller said: " + storeResp.getError()
              + "); pass --createStoreIfNotExists true to create it");
    }
    int currentVersion = storeExists ? storeResp.getStore().getCurrentVersion() : NO_CURRENT_VERSION;
    LOGGER.info(
        storeExists
            ? "Store '{}' exists; proceeding with push"
            : "Store '{}' not found; it will be created after the data validates against the value schema",
        jobArgs.storeName);

    // ONE_KEY pushes go incrementally to the real-time topic to avoid version-topic churn for a
    // single key, but incremental push needs a base version: the first push (no current version)
    // runs as a normal batch push to create it, and every push after that is incremental.
    boolean incrementalOneKeyPush = jobArgs.entityType == EntityType.ONE_KEY && currentVersion > NO_CURRENT_VERSION;
    LOGGER.info(
        "Push mode: {} (entityType={}, currentVersion={})",
        incrementalOneKeyPush ? "INCREMENTAL" : "BATCH",
        jobArgs.entityType,
        currentVersion);

    // Key schema: from the controller for existing stores; the creation default for deferred ones
    // (createStore below registers exactly DEFAULT_KEY_SCHEMA, so the two always agree).
    SchemaInfo schemaInfo;
    if (storeExists) {
      LOGGER.info("Fetching key schema from Venice controller...");
      schemaInfo = fetchKeySchema(jobArgs);
    } else {
      schemaInfo = new SchemaInfo(DEFAULT_KEY_SCHEMA);
    }
    LOGGER.info("Key schema:   {}", schemaInfo.keySchemaStr);
    LOGGER.info("Value schema: {}", valueSchemaStr);
    LOGGER.info(
        "Value schema mode: {} (simpleMode={})",
        jobArgs.entityType == EntityType.KEY_VALUE_RANGE
            ? "RANGE"
            : simpleMode ? "SIMPLE (__laser_reserved_field)" : "COMPLEX (typed fields)",
        simpleMode);

    // Exactly the fields the user listed — emitted verbatim into the value (range `fields` / simple value).
    List<String> emitFields = Arrays.asList(jobArgs.valueFields.split(","));
    LOGGER.info("Value fields (from args): {}", emitFields);

    // Columns to fetch from Snowflake. For range entities the numeric sort_key is computed from the
    // sort-key column, so it must be fetched; add it to the fetch set when the user didn't list it.
    // This never changes what's emitted — the sort key only appears in `fields` if it's in emitFields.
    List<String> fetchFields = emitFields;
    if (jobArgs.entityType == EntityType.KEY_VALUE_RANGE
        && emitFields.stream().noneMatch(f -> f.equalsIgnoreCase(jobArgs.sortKeyField))) {
      fetchFields = new ArrayList<>(emitFields);
      fetchFields.add(jobArgs.sortKeyField);
      LOGGER.info(
          "Sort key '{}' not in --valueFields; fetching it for sort_key ordering only (fetch cols: {})",
          jobArgs.sortKeyField,
          fetchFields);
    }

    Schema combinedSchema = buildCombinedSchema(schemaInfo.keySchemaStr, valueSchemaStr);
    LOGGER.info("Combined Avro schema:\n{}", combinedSchema.toString(true));

    // Read from Snowflake via Spark connector
    SparkSession spark = SparkSession.builder()
        .appName("Whatnot Venice Push Job")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate();

    // ONE_KEY: the key is the entity name itself, passed as a SQL string literal ('<name>'::varchar).
    String keyExpr = jobArgs.entityType == EntityType.ONE_KEY ? "'" + jobArgs.entityName + "'" : jobArgs.keyField;
    String selectQuery =
        buildSelectQuery(jobArgs.sfDatabase, jobArgs.sfSchema, jobArgs.sfTable, keyExpr, fetchFields, jobArgs.limit);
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

    // Snowflake VARIANT/ARRAY/OBJECT columns map to StringType in Spark but hold raw JSON; we must
    // splice them in as-is rather than quote-escape them. Detect them once for both code paths.
    Set<String> variantCols = detectVariantColumns(spark, sfOptions, jobArgs, fetchFields);

    // Store-level push metadata from Snowflake INFORMATION_SCHEMA, written as a single reserved-key
    // row appended below. Null only when --writeMetadata is disabled; otherwise the lookup must
    // succeed (fetchTableMetadataJson throws, failing the push, rather than silently omitting it).
    String metadataJson = jobArgs.writeMetadata ? fetchTableMetadataJson(spark, sfOptions, jobArgs) : null;

    Dataset<Row> df;
    if (jobArgs.entityType == EntityType.KEY_VALUE_RANGE) {
      // Range entities: emit data rows (one per (key, day)) AND manifest rows (one per source key
      // listing the days that exist). Both share the RangeValue schema. The per-item `fields` JSON
      // holds exactly the user-listed value fields (assembled with the same variant-aware logic as
      // the simple path); the sort key is encoded separately as the numeric sort_key.
      Dataset<Row> rawWithFields = rawDf.withColumn(RANGE_FIELDS_COL, buildValueJsonColumn(emitFields, variantCols));
      Dataset<Row> ranged = applyRangeGrouping(spark, rawWithFields, jobArgs.sortKeyField, RANGE_FIELDS_COL);
      df = ranged
          .select(
              struct(
                  col("KEY").alias("key"),
                  struct(
                      col("items").alias("items"),
                      col("available_dates").alias("available_dates"),
                      lit(null).cast("string").alias(SIMPLE_VALUE_FIELD)).alias("value")).alias("row"))
          .select("row.*");
    } else {
      Column jsonValue = buildValueJsonColumn(emitFields, variantCols);
      if (simpleMode) {
        // Value side: a record with a single __laser_reserved_field field holding the JSON string verbatim.
        df = rawDf.select(
            struct(col("KEY").alias("key"), struct(jsonValue.alias(SIMPLE_VALUE_FIELD)).alias("value")).alias("row"))
            .select("row.*");
      } else {
        // Value side: parse the assembled JSON into a typed struct matching the value schema.
        // FAILFAST: the default PERMISSIVE mode silently nulls any field whose JSON value can't be
        // converted to the schema type (e.g. a fractional number into a long), and the null only
        // explodes later at the Avro writer with a misleading message. Fail at parse time instead,
        // with the offending record in the error. Genuinely-null source data in a strict field is
        // NOT caught here (to_json drops null fields, and an absent key parses to null in any
        // mode) — that case still fails at the Avro writer, where the null message is accurate.
        StructType valueSparkSchema = (StructType) SchemaConverters.toSqlType(valueSchema).dataType();
        LOGGER.info("Spark value schema (complex mode):\n{}", valueSparkSchema.treeString());
        df = rawDf.select(
            struct(col("KEY").alias("key"), from_json(jsonValue, valueSparkSchema, FROM_JSON_OPTIONS).alias("value"))
                .alias("row"))
            .select("row.*");
      }
    }

    // Append the store-level metadata row under the single reserved key. If a source row collides
    // with this, it will be detected by duplicate-key detection.
    if (metadataJson != null) {
      StructType metaValueSparkSchema = (StructType) SchemaConverters.toSqlType(valueSchema).dataType();
      df = df.unionByName(buildMetadataRow(spark, metaValueSparkSchema, metadataJson));
      LOGGER.info("Appended metadata row under reserved key '{}'", METADATA_KEY);
    }

    // Write Avro files to S3
    String runId = UUID.randomUUID().toString();
    String avroOutputPath = jobArgs.s3BasePath + "avro/" + jobArgs.sfTable + "/" + runId + "/";

    LOGGER.info("Writing Avro to {}", avroOutputPath);
    df.write().format("avro").option("avroSchema", combinedSchema.toString()).save(avroOutputPath);
    LOGGER.info("Avro files written to: {}", avroOutputPath);

    // The write above is the data<->schema tripwire: FAILFAST from_json catches type mismatches
    // and the strict Avro writer catches nulls in non-nullable fields. Only data that survived
    // both may create the store — so a wrong schema is never registered.
    if (!storeExists) {
      createStore(jobArgs, valueSchemaStr);
    }

    // Push Avro files to Venice via Kafka, retrying transient controller kills
    // (e.g., during a chart rollout that briefly trips OfflinePushMonitor).
    Properties vpjProps = buildVpjProperties(jobArgs, kafkaCreds, avroOutputPath, incrementalOneKeyPush);
    long backoffMs = VPJ_RETRY_INITIAL_BACKOFF_MS;
    for (int attempt = 1; attempt <= VPJ_MAX_ATTEMPTS; attempt++) {
      LOGGER.info("VPJ attempt {}/{} for store: {}", attempt, VPJ_MAX_ATTEMPTS, jobArgs.storeName);
      try (VenicePushJob vpj = new VenicePushJob("Whatnot Venice Push Job: " + jobArgs.storeName, vpjProps)) {
        vpj.run();
        LOGGER.info("Push job completed successfully on attempt {}", attempt);
        return;
      } catch (VeniceException e) {
        String msg = e.getMessage() == null ? "" : e.getMessage();
        boolean killedByController = msg.contains("cancelled job group") || msg.contains("killed by the controller");
        if (!killedByController || attempt == VPJ_MAX_ATTEMPTS) {
          throw e;
        }
        long waitMs = backoffMs + ThreadLocalRandom.current().nextLong(0, VPJ_RETRY_JITTER_MS);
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
   * Detects which of {@code valueFields} are Snowflake VARIANT/ARRAY/OBJECT columns (raw JSON that
   * must be spliced verbatim rather than quote-escaped) by querying INFORMATION_SCHEMA.COLUMNS.
   * Returns the matching column names, lower-cased.
   */
  private static Set<String> detectVariantColumns(
      SparkSession spark,
      Map<String, String> sfOptions,
      JobArgs jobArgs,
      List<String> valueFields) {
    String colList = valueFields.stream().map(f -> "'" + f.toUpperCase() + "'").collect(Collectors.joining(","));
    // Case-insensitive match on both sides: INFORMATION_SCHEMA stores unquoted identifiers upper-cased,
    // but callers may pass --sfTable / --valueFields in any case. UPPER() everything so it just works.
    String typeQuery = "SELECT COLUMN_NAME, DATA_TYPE FROM " + jobArgs.sfDatabase + ".INFORMATION_SCHEMA.COLUMNS"
        + " WHERE UPPER(TABLE_SCHEMA) = '" + jobArgs.sfSchema.toUpperCase() + "'" + " AND UPPER(TABLE_NAME) = '"
        + jobArgs.sfTable.toUpperCase() + "'" + " AND UPPER(COLUMN_NAME) IN (" + colList + ")"
        + " AND UPPER(DATA_TYPE) IN ('VARIANT', 'ARRAY', 'OBJECT')";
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
    return variantCols;
  }

  /**
   * Assembles the given fields into a single JSON-object string Column, omitting nulls (same shape
   * as Snowflake object_construct). Simple columns go through {@code to_json}; VARIANT/ARRAY/OBJECT
   * columns (raw JSON text) are spliced in verbatim to avoid double quote-escaping. Used by both the
   * simple-schema value and the range-mode per-item {@code fields}.
   */
  private static Column buildValueJsonColumn(List<String> fields, Set<String> variantCols) {
    List<String> simpleCols = new ArrayList<>();
    List<String> variantFields = new ArrayList<>();
    for (String field: fields) {
      if (variantCols.contains(field.toLowerCase())) {
        variantFields.add(field);
      } else {
        simpleCols.add(field);
      }
    }

    Map<String, String> jsonOptions = new HashMap<>();
    jsonOptions.put("timestampFormat", JSON_TIMESTAMP_FORMAT);

    List<Column> jsonParts = new ArrayList<>();

    // Simple columns: to_json(struct(...)) → {"a":1,"b":"x"}, strip outer {} to get inner part.
    if (!simpleCols.isEmpty()) {
      Column[] simpleArr = simpleCols.stream().map(functions::col).toArray(Column[]::new);
      Column simpleJson = to_json(struct(simpleArr), jsonOptions);
      Column simpleInner = regexp_replace(simpleJson, "^\\{|\\}$", "");
      // Make empty string null so concat_ws skips it when all simple cols are null.
      jsonParts.add(when(simpleInner.equalTo(lit("")), lit(null)).otherwise(simpleInner));
    }

    // Variant columns: embed raw JSON value, skip if null.
    for (String field: variantFields) {
      jsonParts.add(when(col(field).isNotNull(), concat(lit("\"" + field + "\":"), col(field))));
    }

    return concat(lit("{"), concat_ws(",", jsonParts.toArray(new Column[0])), lit("}"));
  }

  /**
   * Fetches store-level push metadata for the source table from Snowflake INFORMATION_SCHEMA and
   * returns it as a compact JSON object string. Throws if no matching row is found or the lookup
   * fails: when {@code --writeMetadata} is enabled the metadata is part of the push contract, so a
   * missing or failed lookup fails the push rather than silently omitting it (pass
   * {@code --writeMetadata=false} to skip metadata entirely). {@code last_altered} is rendered as a
   * UTC ISO-8601 string independent of session timezone, even though it should already be UTC.
   */
  private static String fetchTableMetadataJson(SparkSession spark, Map<String, String> sfOptions, JobArgs jobArgs) {
    final String colDatabase = "DATABASE";
    final String colSchema = "SCHEMA";
    final String colTableName = "TABLE_NAME";
    final String colLastUpdated = "DBT_TABLE_LAST_UPDATED_AT";
    final String colRowCount = "ROW_COUNT_SNOWFLAKE";
    final String colNumBytes = "NUM_BYTES_SNOWFLAKE";

    String query = String.join(
        "\n",
        "SELECT table_catalog AS " + colDatabase + ",",
        "       table_schema AS " + colSchema + ",",
        "       table_name AS " + colTableName + ",",
        "       to_varchar(convert_timezone('UTC', last_altered), 'YYYY-MM-DD\"T\"HH24:MI:SS.FF3\"Z\"') AS "
            + colLastUpdated + ",",
        "       row_count AS " + colRowCount + ",",
        "       bytes AS " + colNumBytes,
        "FROM " + jobArgs.sfDatabase + ".INFORMATION_SCHEMA.TABLES",
        "WHERE UPPER(TABLE_SCHEMA) = '" + jobArgs.sfSchema.toUpperCase() + "'",
        "  AND UPPER(TABLE_NAME) = '" + jobArgs.sfTable.toUpperCase() + "'");
    LOGGER.info("Querying SF table metadata:\n{}", query);
    try {
      Row[] rows = (Row[]) spark.read()
          .format("net.snowflake.spark.snowflake")
          .options(sfOptions)
          .option("query", query)
          .load()
          .collect();
      if (rows.length == 0) {
        throw new VeniceException(
            "No INFORMATION_SCHEMA.TABLES row for " + jobArgs.sfDatabase + "." + jobArgs.sfSchema + "."
                + jobArgs.sfTable + "; cannot write store metadata (pass --writeMetadata=false to skip)");
      }
      Row r = rows[0];
      Map<String, Object> meta = new LinkedHashMap<>();
      meta.put("metadata_schema_version", METADATA_SCHEMA_VERSION);
      meta.put("dbt_table_last_updated_at", r.getAs(colLastUpdated));
      meta.put("database", r.getAs(colDatabase));
      meta.put("schema", r.getAs(colSchema));
      meta.put("table_name", r.getAs(colTableName));
      meta.put("row_count_snowflake", toLong(r.getAs(colRowCount)));
      meta.put("num_bytes_snowflake", toLong(r.getAs(colNumBytes)));
      String json = new ObjectMapper().writeValueAsString(meta);
      LOGGER.info("Store metadata: {}", json);
      return json;
    } catch (VeniceException e) {
      throw e;
    } catch (Exception e) {
      throw new VeniceException(
          "Failed to fetch store metadata for " + jobArgs.sfDatabase + "." + jobArgs.sfSchema + "." + jobArgs.sfTable
              + " (pass --writeMetadata=false to skip)",
          e);
    }
  }

  private static Long toLong(Object value) {
    return value == null ? null : ((Number) value).longValue();
  }

  /**
   * Builds the single metadata row: Venice key {@link #METADATA_KEY} in every mode (simple,
   * complex, and range). The metadata JSON goes into the {@link #SIMPLE_VALUE_FIELD} field.
   * Nullable value fields stay null, but non-nullable (strict) fields cannot hold null under the
   * value schema, so they are filled with inert zero values: "" / 0 / 0.0 / false / [] / {} and
   * recursively zero-filled records. Consumers only ever project {@link #SIMPLE_VALUE_FIELD} under
   * the metadata key, so the placeholders are never observed. Reuses from_json so the value struct
   * matches the data rows exactly for unionByName.
   */
  private static Dataset<Row> buildMetadataRow(SparkSession spark, StructType valueSparkSchema, String metadataJson) {
    String valueJson;
    try {
      ObjectMapper mapper = new ObjectMapper();
      ObjectNode value = zeroFilledRecord(mapper, valueSparkSchema);
      value.put(SIMPLE_VALUE_FIELD, metadataJson);
      valueJson = mapper.writeValueAsString(value);
    } catch (Exception e) {
      throw new VeniceException("Failed to build metadata row value JSON", e);
    }
    return spark.range(1)
        .select(
            struct(
                lit(METADATA_KEY).alias("key"),
                from_json(lit(valueJson), valueSparkSchema, FROM_JSON_OPTIONS).alias("value")).alias("row"))
        .select("row.*");
  }

  /**
   * A JSON object with every non-nullable field of {@code schema} set to its type's zero value.
   * Nullable fields are omitted: from_json yields null for them, which their union accepts.
   */
  static ObjectNode zeroFilledRecord(ObjectMapper mapper, StructType schema) {
    ObjectNode node = mapper.createObjectNode();
    for (StructField field: schema.fields()) {
      if (!field.nullable()) {
        node.set(field.name(), zeroValue(mapper, field.dataType()));
      }
    }
    return node;
  }

  private static JsonNode zeroValue(ObjectMapper mapper, DataType type) {
    if (type instanceof StructType) {
      return zeroFilledRecord(mapper, (StructType) type);
    }
    if (type instanceof ArrayType) {
      return mapper.createArrayNode();
    }
    if (type instanceof MapType) {
      return mapper.createObjectNode();
    }
    if (type.equals(DataTypes.StringType)) {
      return mapper.getNodeFactory().textNode("");
    }
    if (type.equals(DataTypes.BooleanType)) {
      return mapper.getNodeFactory().booleanNode(false);
    }
    if (type.equals(DataTypes.DoubleType) || type.equals(DataTypes.FloatType)) {
      return mapper.getNodeFactory().numberNode(0.0d);
    }
    if (type.equals(DataTypes.LongType) || type.equals(DataTypes.IntegerType)) {
      return mapper.getNodeFactory().numberNode(0L);
    }
    throw new VeniceException("No zero value for non-nullable metadata-row field of type " + type);
  }

  /**
   * Emits two kinds of Venice rows per source key:
   * <ul>
   *   <li><b>Data row</b> per {@code (KEY, day(sortKey))}: key = {@code "<KEY>#<yyyy-MM-dd>"},
   *       {@code items} = sort_key-ascending array of {sort_key:long_seconds, fields:json},
   *       {@code available_dates} = null.</li>
   *   <li><b>Manifest row</b> per source key: key = bare {@code "<KEY>"}, {@code items} = null,
   *       {@code available_dates} = map of "yyyy-MM-dd" -> item_count for each day that exists. Lets
   *       the client enumerate existing days and size the fan-out for wide-range queries.</li>
   * </ul>
   * Day bucket is UTC. {@code fieldsCol} is a precomputed column holding the per-row {@code fields}
   * JSON (assembled by {@link #buildValueJsonColumn}, sort key already excluded).
   *
   * <p>Output schema: {@code (KEY string, items array<struct<sort_key:bigint,fields:string>>,
   * available_dates map<string,int>)}.
   */
  static Dataset<Row> applyRangeGrouping(
      SparkSession spark,
      Dataset<Row> rawDf,
      String sortKeyField,
      String fieldsCol) {
    LOGGER.info("Grouping by (KEY, day({})) into RangeValue data + manifest rows", sortKeyField);
    rawDf.createOrReplaceTempView("raw_src");

    String dayExpr = "date_format(" + sortKeyField + ", 'yyyy-MM-dd')";
    String sortKeyAsSeconds = "unix_seconds(cast(" + sortKeyField + " as timestamp))";

    // Step 1: group source rows by (KEY, day). Keep the source key and the day around as
    // separate columns so we can derive manifest rows from the same intermediate.
    String groupedSql = String.join(
        "\n",
        "SELECT",
        "  KEY AS source_key,",
        "  " + dayExpr + " AS day,",
        "  sort_array(",
        "    collect_list(",
        "      named_struct(",
        "        'sort_key', " + sortKeyAsSeconds + ",",
        "        'fields',   " + fieldsCol,
        "      )",
        "    ),",
        "    true",
        "  ) AS items",
        "FROM raw_src",
        "WHERE KEY IS NOT NULL AND " + sortKeyField + " IS NOT NULL",
        "GROUP BY source_key, day");
    LOGGER.info("Per-(key, day) grouping SparkSQL:\n{}", groupedSql);
    Dataset<Row> grouped = spark.sql(groupedSql).cache();
    grouped.createOrReplaceTempView("grouped");

    // Step 2a: data rows — one per (source_key, day).
    String dataSql = String.join(
        "\n",
        "SELECT",
        "  concat(source_key, '#', day) AS KEY,",
        "  items AS items,",
        "  cast(NULL AS map<string,int>) AS available_dates",
        "FROM grouped");

    // Step 2b: manifest rows — one per source_key: a map of day -> item count for every day that
    // exists. Each (source_key, day) is one row in `grouped`, so the days are already unique.
    String manifestSql = String.join(
        "\n",
        "SELECT",
        "  source_key AS KEY,",
        "  cast(NULL AS array<struct<sort_key:bigint,fields:string>>) AS items,",
        "  map_from_entries(collect_list(named_struct('date', day, 'count', size(items)))) AS available_dates",
        "FROM grouped",
        "GROUP BY source_key");

    Dataset<Row> dataRows = spark.sql(dataSql);
    Dataset<Row> manifestRows = spark.sql(manifestSql);
    return dataRows.unionByName(manifestRows);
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
      String keyExpr,
      List<String> valueFields,
      int limit) {
    StringBuilder sb = new StringBuilder();
    sb.append("SELECT ").append(keyExpr).append("::varchar AS KEY");
    for (String field: valueFields) {
      sb.append(", ").append(field);
    }
    sb.append("\nFROM ").append(sfDatabase).append(".").append(sfSchema).append(".").append(sfTable);
    if (limit > 0) {
      sb.append("\nLIMIT ").append(limit);
    }
    return sb.toString();
  }

  /** Looks up the store on the controller; an error response means "does not exist". */
  private static StoreResponse fetchStore(JobArgs jobArgs) {
    try (ControllerClient client = new ControllerClient(jobArgs.clusterName, jobArgs.controllerUrl)) {
      return client.getStore(jobArgs.storeName);
    }
  }

  /**
   * Creates the store with a default {@code "string"} key schema, the resolved value schema, and
   * Whatnot defaults for compression strategy and batch-get limit. Called only after the Avro
   * write has validated the data against the value schema — never before, so a data<->schema
   * mismatch can't leave a wrong (and irreplaceable) schema registered on a fresh store.
   */
  private static void createStore(JobArgs jobArgs, String valueSchemaStr) {
    try (ControllerClient client = new ControllerClient(jobArgs.clusterName, jobArgs.controllerUrl)) {
      UpdateStoreQueryParams params = new UpdateStoreQueryParams().setCompressionStrategy(DEFAULT_COMPRESSION_STRATEGY)
          .setBatchGetLimit(DEFAULT_BATCH_GET_LIMIT)
          .setStorageQuotaInByte(DEFAULT_STORAGE_QUOTA_BYTES)
          .setReadQuotaInCU(DEFAULT_READ_QUOTA_CU)
          .setPartitionCount(DEFAULT_PARTITION_COUNT)
          .setReadComputationEnabled(jobArgs.readComputeEnabled)
          // Let VPJ register evolved value schemas itself (new nullable fields from dbt, etc.).
          // The controller still enforces FULL compatibility on every registration, and by this
          // point the Avro write has already validated the data against the schema being pushed.
          .setAutoSchemaPushJobEnabled(true);
      if (jobArgs.entityType == EntityType.ONE_KEY) {
        params.setHybridRewindSeconds(ONE_KEY_HYBRID_REWIND_SECONDS)
            .setHybridOffsetLagThreshold(ONE_KEY_HYBRID_OFFSET_LAG_THRESHOLD)
            .setIncrementalPushEnabled(true);
        LOGGER.info(
            "ONE_KEY store: configuring as hybrid (rewindSeconds={}, offsetLagThreshold={}) with incremental push enabled",
            ONE_KEY_HYBRID_REWIND_SECONDS,
            ONE_KEY_HYBRID_OFFSET_LAG_THRESHOLD);
      }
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

  private static Properties buildVpjProperties(
      JobArgs jobArgs,
      KafkaCredentials kafkaCreds,
      String avroPath,
      boolean incrementalPush) {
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
    // Forward the kafka.* settings above to the incremental-push writer's producer; without this it
    // defaults to PLAINTEXT and can't reach the SASL_SSL broker.
    props.put("pass.through.config.prefixes.list", "kafka.");

    // VPJ operational settings
    props.put("controller.request.retry.attempts", "5");
    props.put("venice.writer.close.timeout.ms", "500");
    props.put("pubsub.producer.use.high.throughput.defaults", "true");
    props.put("push.job.status.upload.enable", "false");
    props.put("poll.job.status.interval.ms", "1000");
    if (jobArgs.allowDuplicateKey) {
      props.put("allow.duplicate.key", "true");
    }
    if (incrementalPush) {
      props.put("incremental.push", "true");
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
        argMap.get("--entityName"),
        argMap.get("--valueFields"),
        argMap.get("--s3BasePath"),
        Integer.parseInt(argMap.getOrDefault("--limit", "-1")),
        Boolean.parseBoolean(argMap.getOrDefault("--allowDuplicateKey", "false")),
        Boolean.parseBoolean(argMap.getOrDefault("--createStoreIfNotExists", "false")),
        EntityType.fromArg(argMap.get("--entityType")),
        argMap.get("--sortKey"),
        Boolean.parseBoolean(argMap.getOrDefault("--writeMetadata", "true")),
        Boolean.parseBoolean(argMap.getOrDefault("--readComputeEnabled", "true")));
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
        + "--sfTable <database>.<schema>.<table> "
        + "--entityName <name> --keyField <field> (keyField not allowed for ONE_KEY) " + "--valueFields <f1,f2,...> "
        + "[--clusterName <cluster>] [--valueSchema <json>] " + "[--s3BasePath <s3://bucket/>] [--limit <n>] "
        + "[--allowDuplicateKey <true|false>] [--createStoreIfNotExists <true|false>] "
        + "--entityType KEY_VALUE|KEY_VALUE_RANGE|ONE_KEY [--sortKey <field>] [--writeMetadata <true|false>] "
        + "[--readComputeEnabled <true|false>]";

    final String controllerUrl;
    final String clusterName;
    final String storeName;
    final String valueSchema; // null = use default simple schema
    final String sfDatabase;
    final String sfSchema;
    final String sfTable;
    final String keyField;
    final String entityName;
    final String valueFields;
    final String s3BasePath;
    final int limit; // -1 = no limit
    final boolean allowDuplicateKey;
    final boolean createStoreIfNotExists;
    final EntityType entityType; // KEY_VALUE, KEY_VALUE_RANGE, or ONE_KEY
    final String sortKeyField; // required when entityType=KEY_VALUE_RANGE
    final boolean writeMetadata; // write the store-level metadata row (default true)
    final boolean readComputeEnabled; // enable read compute (default true)

    JobArgs(
        String controllerUrl,
        String clusterName,
        String storeName,
        String valueSchema,
        String sfDatabase,
        String sfSchema,
        String sfTable,
        String keyField,
        String entityName,
        String valueFields,
        String s3BasePath,
        int limit,
        boolean allowDuplicateKey,
        boolean createStoreIfNotExists,
        EntityType entityType,
        String sortKeyField,
        boolean writeMetadata,
        boolean readComputeEnabled) {
      if (controllerUrl == null || storeName == null || sfTable == null || entityName == null || valueFields == null
          || s3BasePath == null) {
        throw new IllegalArgumentException("Missing required arguments. " + USAGE);
      }
      if (entityType == EntityType.ONE_KEY) {
        if (keyField != null) {
          throw new IllegalArgumentException(
              "--keyField is not supported for --entityType=ONE_KEY (the key is the entity name)");
        }
      } else if (keyField == null) {
        throw new IllegalArgumentException("--keyField is required when --entityType=" + entityType);
      }
      if (entityType == EntityType.KEY_VALUE_RANGE) {
        if (sortKeyField == null) {
          throw new IllegalArgumentException("--sortKey is required when --entityType=KEY_VALUE_RANGE");
        }
        if (allowDuplicateKey) {
          throw new IllegalArgumentException("--allowDuplicateKey is not supported for --entityType=KEY_VALUE_RANGE");
        }
        if (valueSchema != null) {
          throw new IllegalArgumentException(
              "--valueSchema is not allowed for --entityType=KEY_VALUE_RANGE (schema is fixed)");
        }
      }
      if (entityType == EntityType.ONE_KEY && sortKeyField != null) {
        throw new IllegalArgumentException("--sortKey is not supported for --entityType=ONE_KEY");
      }
      this.controllerUrl = controllerUrl;
      this.clusterName = clusterName;
      this.storeName = storeName;
      this.valueSchema = valueSchema;
      this.sfDatabase = sfDatabase;
      this.sfSchema = sfSchema;
      this.sfTable = sfTable;
      this.keyField = keyField;
      this.entityName = entityName;
      this.valueFields = valueFields;
      this.s3BasePath = s3BasePath.endsWith("/") ? s3BasePath : s3BasePath + "/";
      this.limit = limit;
      this.allowDuplicateKey = allowDuplicateKey;
      this.createStoreIfNotExists = createStoreIfNotExists;
      this.entityType = entityType;
      this.sortKeyField = sortKeyField;
      this.writeMetadata = writeMetadata;
      this.readComputeEnabled = readComputeEnabled;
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
