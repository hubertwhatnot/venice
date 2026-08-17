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
  // ---------------------------------------------------------------------------------------------
  // EntityType
  // ---------------------------------------------------------------------------------------------
  @Test
  public void testEntityTypeFromArgResolvesAllValues() {
    assertEquals(WhatnotVenicePushJob.EntityType.fromArg("KEY_VALUE"), WhatnotVenicePushJob.EntityType.KEY_VALUE);
    assertEquals(
        WhatnotVenicePushJob.EntityType.fromArg("KEY_VALUE_RANGE"),
        WhatnotVenicePushJob.EntityType.KEY_VALUE_RANGE);
    assertEquals(WhatnotVenicePushJob.EntityType.fromArg("ONE_KEY"), WhatnotVenicePushJob.EntityType.ONE_KEY);
  }

  @Test
  public void testEntityTypeFromArgRejectsMissingAndUnknown() {
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.EntityType.fromArg(null));
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.EntityType.fromArg("key_value"));
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.EntityType.fromArg("BOGUS"));
  }

  // ---------------------------------------------------------------------------------------------
  // Schema helpers
  // ---------------------------------------------------------------------------------------------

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

  @Test
  public void testRangeEntityValueSchemaShape() {
    Schema schema = new Schema.Parser().parse(WhatnotVenicePushJob.RANGE_ENTITY_VALUE_SCHEMA);
    assertEquals(schema.getName(), "RangeValue");
    assertEquals(schema.getFields().size(), 3);
    assertEquals(schema.getFields().get(0).name(), "items");
    assertEquals(schema.getFields().get(1).name(), "available_dates");
    assertEquals(schema.getFields().get(2).name(), WhatnotVenicePushJob.SIMPLE_VALUE_FIELD);

    // items: nullable array of {sort_key: long, fields: string}
    Schema itemsSchema = schema.getField("items").schema().getTypes().get(1);
    assertEquals(itemsSchema.getType(), Schema.Type.ARRAY);
    Schema itemSchema = itemsSchema.getElementType();
    assertEquals(itemSchema.getField("sort_key").schema().getType(), Schema.Type.LONG);
    assertEquals(itemSchema.getField("fields").schema().getType(), Schema.Type.STRING);

    // available_dates: nullable map<string, int>
    Schema datesSchema = schema.getField("available_dates").schema().getTypes().get(1);
    assertEquals(datesSchema.getType(), Schema.Type.MAP);
    assertEquals(datesSchema.getValueType().getType(), Schema.Type.INT);
  }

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

  // ---------------------------------------------------------------------------------------------
  // Snowflake SELECT query
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testBuildSelectQueryWithoutLimit() {
    String query = WhatnotVenicePushJob
        .buildSelectQuery("PROD", "LASER", "MY_TABLE", "user_id", Arrays.asList("col_a", "col_b"), -1);
    assertEquals(query, "SELECT user_id::varchar AS KEY, col_a, col_b\nFROM PROD.LASER.MY_TABLE");
  }

  @Test
  public void testBuildSelectQueryWithLimit() {
    String query =
        WhatnotVenicePushJob.buildSelectQuery("PROD", "LASER", "MY_TABLE", "id", Collections.singletonList("c"), 100);
    assertEquals(query, "SELECT id::varchar AS KEY, c\nFROM PROD.LASER.MY_TABLE\nLIMIT 100");
  }

  // ---------------------------------------------------------------------------------------------
  // Arg parsing and JobArgs validation
  // ---------------------------------------------------------------------------------------------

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

    // s3BasePath gains a trailing slash
    assertEquals(jobArgs.s3BasePath, "s3://bucket/prefix/");
  }

  @Test
  public void testParseArgsPreservesTrailingSlashOnS3BasePath() {
    Map<String, String> args = validArgMap();
    args.put("--s3BasePath", "s3://bucket/prefix/");
    assertEquals(WhatnotVenicePushJob.parseArgs(toArgv(args)).s3BasePath, "s3://bucket/prefix/");
  }

  @Test
  public void testParseArgsRejectsNonFullyQualifiedSfTable() {
    Map<String, String> args = validArgMap();
    args.put("--sfTable", "LASER.MY_ENTITY");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
  }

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

  @Test
  public void testParseArgsRejectsKeyFieldForOneKey() {
    Map<String, String> args = validArgMap();
    args.put("--entityType", "ONE_KEY");
    // keyField still present from validArgMap
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
  }

  @Test
  public void testParseArgsAcceptsOneKeyWithoutKeyField() {
    Map<String, String> args = validArgMap();
    args.put("--entityType", "ONE_KEY");
    args.remove("--keyField");
    WhatnotVenicePushJob.JobArgs jobArgs = WhatnotVenicePushJob.parseArgs(toArgv(args));
    assertEquals(jobArgs.entityType, WhatnotVenicePushJob.EntityType.ONE_KEY);
    assertNull(jobArgs.keyField);
  }

  @Test
  public void testParseArgsRejectsMissingKeyFieldForKeyValue() {
    Map<String, String> args = validArgMap();
    args.remove("--keyField");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
  }

  @Test
  public void testParseArgsRangeRequiresSortKey() {
    Map<String, String> args = validArgMap();
    args.put("--entityType", "KEY_VALUE_RANGE");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));

    args.put("--sortKey", "created_at");
    WhatnotVenicePushJob.JobArgs jobArgs = WhatnotVenicePushJob.parseArgs(toArgv(args));
    assertEquals(jobArgs.sortKeyField, "created_at");
  }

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

  @Test
  public void testParseArgsRejectsSortKeyForOneKey() {
    Map<String, String> args = validArgMap();
    args.put("--entityType", "ONE_KEY");
    args.remove("--keyField");
    args.put("--sortKey", "created_at");
    assertThrows(IllegalArgumentException.class, () -> WhatnotVenicePushJob.parseArgs(toArgv(args)));
  }

  // ---------------------------------------------------------------------------------------------
  // VPJ properties
  // ---------------------------------------------------------------------------------------------

  private static WhatnotVenicePushJob.JobArgs jobArgs(Map<String, String> argMap) {
    return WhatnotVenicePushJob.parseArgs(toArgv(argMap));
  }

  @Test
  public void testBuildVpjPropertiesCore() {
    Properties props = WhatnotVenicePushJob.buildVpjProperties(
        jobArgs(validArgMap()),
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

    // Flags default off
    assertNull(props.getProperty("allow.duplicate.key"));
    assertNull(props.getProperty("incremental.push"));
  }

  @Test
  public void testBuildVpjPropertiesIncrementalPushFlag() {
    Properties props = WhatnotVenicePushJob.buildVpjProperties(
        jobArgs(validArgMap()),
        new WhatnotVenicePushJob.KafkaCredentials("u", "p"),
        "s3://bucket/avro/",
        true);
    assertEquals(props.getProperty("incremental.push"), "true");
  }

  @Test
  public void testBuildVpjPropertiesAllowDuplicateKeyFlag() {
    Map<String, String> args = validArgMap();
    args.put("--allowDuplicateKey", "true");
    Properties props = WhatnotVenicePushJob
        .buildVpjProperties(jobArgs(args), new WhatnotVenicePushJob.KafkaCredentials("u", "p"), "s3://b/a/", false);
    assertEquals(props.getProperty("allow.duplicate.key"), "true");
  }

  // ---------------------------------------------------------------------------------------------
  // Metadata row zero-fill
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testZeroFilledRecordFillsOnlyNonNullableFields() {
    StructType schema = new StructType(
        new StructField[] { new StructField("s", DataTypes.StringType, false, Metadata.empty()),
            new StructField("l", DataTypes.LongType, false, Metadata.empty()),
            new StructField("i", DataTypes.IntegerType, false, Metadata.empty()),
            new StructField("b", DataTypes.BooleanType, false, Metadata.empty()),
            new StructField("d", DataTypes.DoubleType, false, Metadata.empty()),
            new StructField("arr", DataTypes.createArrayType(DataTypes.StringType), false, Metadata.empty()),
            new StructField(
                "m",
                DataTypes.createMapType(DataTypes.StringType, DataTypes.LongType),
                false,
                Metadata.empty()),
            new StructField("nullable", DataTypes.StringType, true, Metadata.empty()) });

    ObjectNode node = WhatnotVenicePushJob.zeroFilledRecord(new ObjectMapper(), schema);

    assertEquals(node.get("s").asText(), "");
    assertEquals(node.get("l").asLong(), 0L);
    assertEquals(node.get("i").asLong(), 0L);
    assertFalse(node.get("b").asBoolean());
    assertEquals(node.get("d").asDouble(), 0.0d);
    assertTrue(node.get("arr").isArray());
    assertEquals(node.get("arr").size(), 0);
    assertTrue(node.get("m").isObject());
    // Nullable fields are omitted entirely (JSON null by absence)
    assertNull(node.get("nullable"));
  }

  @Test
  public void testZeroFilledRecordRecursesIntoNestedStructs() {
    StructType inner =
        new StructType(new StructField[] { new StructField("inner_s", DataTypes.StringType, false, Metadata.empty()) });
    StructType schema = new StructType(new StructField[] { new StructField("nested", inner, false, Metadata.empty()) });

    ObjectNode node = WhatnotVenicePushJob.zeroFilledRecord(new ObjectMapper(), schema);
    assertEquals(node.get("nested").get("inner_s").asText(), "");
  }
}
