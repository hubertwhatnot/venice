package com.whatnot.venice.pushjob;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.testng.annotations.Test;


/**
 * Unit tests for the pure static helpers of {@link WhatnotVenicePushJob}. Spark-session-dependent
 * logic (range grouping) is covered separately in {@link WhatnotVenicePushJobRangeGroupingTest}.
 */
public class WhatnotVenicePushJobTest {
  /** {@code --entityType} resolves to the enum; a missing or unknown value fails with a usage error. */
  @Test
  public void testEntityTypeFromArg() {
    assertEquals(WhatnotVenicePushJob.EntityType.fromArg("KEY_VALUE"), WhatnotVenicePushJob.EntityType.KEY_VALUE);
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.EntityType.fromArg(null));
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.EntityType.fromArg("BOGUS"));
  }

  /**
   * When no --valueSchema is given, the store gets a generated "simple" schema: a record with one
   * nullable string field holding the JSON-stringified value. Pins its exact shape and name sanitization.
   */
  @Test
  public void testBuildDefaultSimpleSchemaIsValidAvroWithSingleNullableStringField() {
    Schema schema = new Schema.Parser().parse(WhatnotVenicePushJob.buildDefaultSimpleSchema("venice-my-store"));

    // Store name dashes are not valid in Avro names and must be converted
    assertEquals(schema.getName(), "venice_my_store");
    assertEquals(schema.getNamespace(), "com.whatnot.venice");
    assertEquals(schema.getType(), Schema.Type.RECORD);
    assertEquals(schema.getFields().size(), 1);

    Schema.Field field = schema.getFields().get(0);
    assertEquals(field.name(), WhatnotVenicePushJob.SIMPLE_VALUE_FIELD);
    assertEquals(field.schema().getType(), Schema.Type.UNION);
    assertEquals(field.schema().getTypes().get(0).getType(), Schema.Type.NULL);
    assertEquals(field.schema().getTypes().get(1).getType(), Schema.Type.STRING);
  }

  /**
   * Simple-vs-complex schema detection picks the data transformation (JSON blob vs typed struct),
   * so misclassification silently changes what gets pushed. Covers both false-positive directions.
   */
  @Test
  public void testIsSimpleSchema() {
    Schema simple = new Schema.Parser().parse(WhatnotVenicePushJob.buildDefaultSimpleSchema("store"));
    assertTrue(WhatnotVenicePushJob.isSimpleSchema(simple));

    Schema complex = new Schema.Parser().parse(
        "{\"type\":\"record\",\"name\":\"V\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"string\"},{\"name\":\"b\",\"type\":\"long\"}]}");
    assertFalse(WhatnotVenicePushJob.isSimpleSchema(complex));

    // Single field, but not the reserved field name
    Schema wrongField = new Schema.Parser()
        .parse("{\"type\":\"record\",\"name\":\"V\",\"fields\":[{\"name\":\"other\",\"type\":\"string\"}]}");
    assertFalse(WhatnotVenicePushJob.isSimpleSchema(wrongField));

    assertFalse(WhatnotVenicePushJob.isSimpleSchema(Schema.create(Schema.Type.STRING)));
  }

  /**
   * Readers of range stores depend on these field names and types (items.sort_key long, day-count
   * map). Pins the client-facing contract of the fixed RangeValue schema.
   */
  @Test
  public void testRangeEntityValueSchemaPublicContract() {
    // Clients depend on these field names and item types; the rest of the shape is covered by the
    // range-grouping output test.
    Schema schema = new Schema.Parser().parse(WhatnotVenicePushJob.RANGE_ENTITY_VALUE_SCHEMA);
    Schema itemSchema = schema.getField("items").schema().getTypes().get(1).getElementType();
    assertEquals(itemSchema.getField("sort_key").schema().getType(), Schema.Type.LONG);
    assertEquals(itemSchema.getField("fields").schema().getType(), Schema.Type.STRING);
    Schema datesSchema = schema.getField("available_dates").schema().getTypes().get(1);
    assertEquals(datesSchema.getValueType().getType(), Schema.Type.INT);
    assertTrue(schema.getField(WhatnotVenicePushJob.SIMPLE_VALUE_FIELD) != null);
  }

  /**
   * The VPJ input file schema is exactly {key, value} wrapping the store schemas untouched — VPJ
   * matches these fields against the store, so any drift breaks schema validation at push time.
   */
  @Test
  public void testBuildCombinedSchemaWrapsKeyAndValue() {
    String valueSchemaStr = WhatnotVenicePushJob.buildDefaultSimpleSchema("store");
    Schema combined = WhatnotVenicePushJob.buildCombinedSchema("\"string\"", valueSchemaStr);

    assertEquals(combined.getName(), "VeniceInput");
    assertEquals(combined.getNamespace(), "com.whatnot.venice");
    assertEquals(combined.getFields().size(), 2);
    assertEquals(combined.getField("key").schema().getType(), Schema.Type.STRING);
    assertEquals(combined.getField("value").schema(), new Schema.Parser().parse(valueSchemaStr));
  }

  /** The generated Snowflake SQL is the extraction contract: key cast to varchar, raw value columns. */
  @Test
  public void testBuildSelectQueryWithoutLimit() {
    String query = WhatnotVenicePushJob
        .buildSelectQuery("PROD", "LASER", "MY_TABLE", "user_id", Arrays.asList("col_a", "col_b"), -1);
    assertEquals(query, "SELECT user_id::varchar AS KEY, col_a, col_b\nFROM PROD.LASER.MY_TABLE");
  }

  /** {@code --limit} (used for smoke-testing pushes) appends a LIMIT clause; -1 means none. */
  @Test
  public void testBuildSelectQueryWithLimit() {
    String query =
        WhatnotVenicePushJob.buildSelectQuery("PROD", "LASER", "MY_TABLE", "id", Collections.singletonList("c"), 100);
    assertEquals(query, "SELECT id::varchar AS KEY, c\nFROM PROD.LASER.MY_TABLE\nLIMIT 100");
  }

  private static Map<String, String> validArgMap() {
    Map<String, String> args = new HashMap<>();
    args.put("--controllerUrl", "http://controller:5555");
    args.put("--storeName", "venice-my-entity");
    args.put("--sfTable", "PROD.LASER.MY_ENTITY");
    args.put("--keyField", "user_id");
    args.put("--entityName", "my_entity");
    args.put("--valueFields", "a,b,c");
    args.put("--s3BasePath", "s3://bucket/prefix");
    args.put("--entityType", "KEY_VALUE");
    return args;
  }

  private static String[] toArgv(Map<String, String> argMap) {
    return argMap.entrySet()
        .stream()
        .flatMap(e -> java.util.stream.Stream.of(e.getKey(), e.getValue()))
        .toArray(String[]::new);
  }

  /**
   * The CLI is the contract with Dagster/EMR: pins every parsed field, every default value, the
   * Snowflake FQN decomposition, and s3BasePath slash normalization.
   */
  @Test
  public void testParseArgsHappyPathAndDefaults() {
    WhatnotVenicePushJob.JobArgs jobArgs = WhatnotVenicePushJob.parseArgs(toArgv(validArgMap()));

    assertEquals(jobArgs.controllerUrl, "http://controller:5555");
    assertEquals(jobArgs.storeName, "venice-my-entity");
    assertEquals(jobArgs.sfDatabase, "PROD");
    assertEquals(jobArgs.sfSchema, "LASER");
    assertEquals(jobArgs.sfTable, "MY_ENTITY");
    assertEquals(jobArgs.keyField, "user_id");
    assertEquals(jobArgs.entityName, "my_entity");
    assertEquals(jobArgs.valueFields, "a,b,c");
    assertEquals(jobArgs.entityType, WhatnotVenicePushJob.EntityType.KEY_VALUE);

    // Defaults
    assertEquals(jobArgs.clusterName, "venice-cluster0");
    assertNull(jobArgs.valueSchema);
    assertEquals(jobArgs.limit, -1);
    assertFalse(jobArgs.allowDuplicateKey);
    assertFalse(jobArgs.createStoreIfNotExists);
    assertNull(jobArgs.sortKeyField);
    assertTrue(jobArgs.writeMetadata);
    assertTrue(jobArgs.readComputeEnabled);

    // s3BasePath gains a trailing slash, and an existing slash is not doubled
    assertEquals(jobArgs.s3BasePath, "s3://bucket/prefix/");
    Map<String, String> withSlash = validArgMap();
    withSlash.put("--s3BasePath", "s3://bucket/prefix/");
    assertEquals(WhatnotVenicePushJob.parseArgs(toArgv(withSlash)).s3BasePath, "s3://bucket/prefix/");
  }

  /** {@code --sfTable} must be a 3-part {@code db.schema.table} FQN — anything else fails fast. */
  @Test
  public void testParseArgsRejectsNonFullyQualifiedSfTable() {
    Map<String, String> args = validArgMap();
    args.put("--sfTable", "LASER.MY_ENTITY");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
  }

  /** Dropping any one of the six required args fails fast instead of NPE-ing mid-job. */
  @Test
  public void testParseArgsRejectsMissingRequiredArgs() {
    for (String required: Arrays
        .asList("--controllerUrl", "--storeName", "--sfTable", "--entityName", "--valueFields", "--s3BasePath")) {
      Map<String, String> args = validArgMap();
      args.remove(required);
      // If this throws the wrong type or nothing, the failing `required` value is visible in the trace
      assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
    }
  }

  /** ONE_KEY stores derive the key from the entity name, so an explicit {@code --keyField} is a mistake. */
  @Test
  public void testParseArgsRejectsKeyFieldForOneKey() {
    Map<String, String> args = validArgMap();
    args.put("--entityType", "ONE_KEY");
    // keyField still present from validArgMap
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
  }

  /** The valid ONE_KEY shape: no {@code --keyField}, key comes from the entity name. */
  @Test
  public void testParseArgsAcceptsOneKeyWithoutKeyField() {
    Map<String, String> args = validArgMap();
    args.put("--entityType", "ONE_KEY");
    args.remove("--keyField");
    WhatnotVenicePushJob.JobArgs jobArgs = WhatnotVenicePushJob.parseArgs(toArgv(args));
    assertEquals(jobArgs.entityType, WhatnotVenicePushJob.EntityType.ONE_KEY);
    assertNull(jobArgs.keyField);
  }

  /** KEY_VALUE (and RANGE) stores have per-row keys, so {@code --keyField} is mandatory. */
  @Test
  public void testParseArgsRejectsMissingKeyFieldForKeyValue() {
    Map<String, String> args = validArgMap();
    args.remove("--keyField");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
  }

  /** Range stores bucket rows by day of the sort key, so {@code --sortKey} is mandatory for RANGE. */
  @Test
  public void testParseArgsRangeRequiresSortKey() {
    Map<String, String> args = validArgMap();
    args.put("--entityType", "KEY_VALUE_RANGE");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));

    args.put("--sortKey", "created_at");
    WhatnotVenicePushJob.JobArgs jobArgs = WhatnotVenicePushJob.parseArgs(toArgv(args));
    assertEquals(jobArgs.sortKeyField, "created_at");
  }

  /**
   * Range mode owns its schema (fixed RangeValue) and its key grouping, so user-supplied
   * {@code --valueSchema} or {@code --allowDuplicateKey} would be silently ignored — reject instead.
   */
  @Test
  public void testParseArgsRangeRejectsDuplicateKeyAndValueSchema() {
    Map<String, String> rangeArgs = validArgMap();
    rangeArgs.put("--entityType", "KEY_VALUE_RANGE");
    rangeArgs.put("--sortKey", "created_at");

    Map<String, String> withDupKey = new HashMap<>(rangeArgs);
    withDupKey.put("--allowDuplicateKey", "true");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(withDupKey)));

    Map<String, String> withValueSchema = new HashMap<>(rangeArgs);
    withValueSchema.put("--valueSchema", "{\"type\":\"string\"}");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(withValueSchema)));
  }

  /** ONE_KEY stores have no row ordering, so {@code --sortKey} is meaningless and rejected. */
  @Test
  public void testParseArgsRejectsSortKeyForOneKey() {
    Map<String, String> args = validArgMap();
    args.put("--entityType", "ONE_KEY");
    args.remove("--keyField");
    args.put("--sortKey", "created_at");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
  }

  /**
   * The properties handed to VenicePushJob drive real production behavior (controller discovery,
   * Spark data-writer mode, Kafka SASL auth + forwarding to executors). Pins the full default set.
   */
  @Test
  public void testBuildVpjPropertiesCoreAndDefaults() {
    Properties props = WhatnotVenicePushJob.buildVpjProperties(
        WhatnotVenicePushJob.parseArgs(toArgv(validArgMap())),
        new WhatnotVenicePushJob.KafkaCredentials("the-user", "the-secret"),
        "s3://bucket/prefix/avro/",
        false);

    assertEquals(props.getProperty("venice.discover.urls"), "http://controller:5555");
    assertEquals(props.getProperty("venice.store.name"), "venice-my-entity");
    assertEquals(props.getProperty("venice.cluster.name"), "venice-cluster0");
    assertEquals(props.getProperty("input.path"), "s3://bucket/prefix/avro/");
    assertEquals(props.getProperty("spark.native.input.format.enabled"), "true");
    assertEquals(
        props.getProperty("data.writer.compute.job.class"),
        "com.linkedin.venice.spark.datawriter.jobs.DataWriterSparkJob");

    // Kafka SASL plumbing: credentials in the JAAS config and forwarded to the writer's producer
    assertEquals(props.getProperty("kafka.security.protocol"), "SASL_SSL");
    assertTrue(props.getProperty("kafka.sasl.jaas.config").contains("username=\"the-user\""));
    assertTrue(props.getProperty("kafka.sasl.jaas.config").contains("password=\"the-secret\""));
    assertEquals(props.getProperty("pass.through.config.prefixes.list"), "kafka.");

    // Optional flags must be absent (not "false") when disabled
    assertNull(props.getProperty("allow.duplicate.key"));
    assertNull(props.getProperty("incremental.push"));
  }

  /** Opt-in flags ({@code incremental.push}, {@code allow.duplicate.key}) appear only when enabled. */
  @Test
  public void testBuildVpjPropertiesEnabledFlags() {
    Map<String, String> args = validArgMap();
    args.put("--allowDuplicateKey", "true");
    Properties props = WhatnotVenicePushJob.buildVpjProperties(
        WhatnotVenicePushJob.parseArgs(toArgv(args)),
        new WhatnotVenicePushJob.KafkaCredentials("u", "p"),
        "s3://b/a/",
        true);
    assertEquals(props.getProperty("incremental.push"), "true");
    assertEquals(props.getProperty("allow.duplicate.key"), "true");
  }

  /**
   * The reserved metadata row must satisfy the value schema, so every non-nullable field (including
   * nested ones) gets a type-appropriate zero value while nullable fields stay absent.
   */
  @Test
  public void testZeroFilledRecordFillsOnlyNonNullableFields() {
    StructType inner =
        new StructType(new StructField[] { new StructField("inner_s", DataTypes.StringType, false, Metadata.empty()) });
    StructType schema = new StructType(
        new StructField[] { new StructField("s", DataTypes.StringType, false, Metadata.empty()),
            new StructField("l", DataTypes.LongType, false, Metadata.empty()),
            new StructField("b", DataTypes.BooleanType, false, Metadata.empty()),
            new StructField("d", DataTypes.DoubleType, false, Metadata.empty()),
            new StructField("arr", DataTypes.createArrayType(DataTypes.StringType), false, Metadata.empty()),
            new StructField(
                "m",
                DataTypes.createMapType(DataTypes.StringType, DataTypes.LongType),
                false,
                Metadata.empty()),
            new StructField("nested", inner, false, Metadata.empty()),
            new StructField("nullable", DataTypes.StringType, true, Metadata.empty()) });

    ObjectNode node = WhatnotVenicePushJob.zeroFilledRecord(new ObjectMapper(), schema);

    assertEquals(node.get("s").asText(), "");
    assertEquals(node.get("l").asLong(), 0L);
    assertFalse(node.get("b").asBoolean());
    assertEquals(node.get("d").asDouble(), 0.0d);
    assertTrue(node.get("arr").isArray());
    assertEquals(node.get("arr").size(), 0);
    assertTrue(node.get("m").isObject());
    assertEquals(node.get("nested").get("inner_s").asText(), "");
    // Nullable fields are omitted entirely (JSON null by absence)
    assertNull(node.get("nullable"));
  }
}
