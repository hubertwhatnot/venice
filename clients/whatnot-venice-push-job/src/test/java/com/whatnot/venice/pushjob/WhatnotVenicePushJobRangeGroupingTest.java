package com.whatnot.venice.pushjob;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;


/**
 * Tests for {@link WhatnotVenicePushJob#applyRangeGrouping} using a local SparkSession. Pins the
 * KEY_VALUE_RANGE output contract: one data row per (key, UTC day) with sort_key-ascending items,
 * plus one manifest row per key mapping each existing day to its item count.
 */
public class WhatnotVenicePushJobRangeGroupingTest {
  // 2024-01-01T00:00:00Z
  private static final long DAY1_UTC = 1704067200L;
  // 2024-01-02T00:00:00Z
  private static final long DAY2_UTC = DAY1_UTC + 86400L;

  private SparkSession spark;

  @BeforeClass
  public void setUp() {
    spark = SparkSession.builder()
        .appName(WhatnotVenicePushJobRangeGroupingTest.class.getSimpleName())
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate();
  }

  @AfterClass
  public void tearDown() {
    if (spark != null) {
      spark.stop();
    }
  }

  /**
   * End-to-end through real Spark SQL: multi-day events for two keys become per-(key, day) data rows
   * with sort_key-ascending items plus one manifest row per key, while null keys/sort keys drop out.
   */
  @Test
  public void testRangeGroupingProducesDataAndManifestRows() {
    StructType schema = new StructType(
        new StructField[] { new StructField("KEY", DataTypes.StringType, true, Metadata.empty()),
            new StructField("event_ts", DataTypes.TimestampType, true, Metadata.empty()),
            new StructField("fields_json", DataTypes.StringType, true, Metadata.empty()) });

    List<Row> rows = new ArrayList<>(
        Arrays.asList(
            // Key A, day 1: two events, deliberately out of order to verify sort_key-ascending output
            RowFactory.create("A", tsAt(DAY1_UTC, 10), "a-late"),
            RowFactory.create("A", tsAt(DAY1_UTC, 9), "a-early"),
            // Key A, day 2: one event
            RowFactory.create("A", tsAt(DAY2_UTC, 5), "a-day2"),
            // Key B, day 1: one event
            RowFactory.create("B", tsAt(DAY1_UTC, 12), "b-only"),
            // Rows with null key or null sort key must be filtered out
            RowFactory.create(null, tsAt(DAY1_UTC, 1), "null-key"),
            RowFactory.create("C", null, "null-sort-key")));

    Dataset<Row> input = spark.createDataFrame(rows, schema);
    Dataset<Row> result = WhatnotVenicePushJob.applyRangeGrouping(spark, input, "event_ts", "fields_json");

    Map<String, Row> byKey = result.collectAsList().stream().collect(Collectors.toMap(r -> r.getString(0), r -> r));

    // 3 data rows + 2 manifest rows; key C contributed nothing
    assertEquals(byKey.size(), 5, "Unexpected rows: " + byKey.keySet());

    // --- Data rows ---
    Row aDay1 = byKey.get("A#2024-01-01");
    List<Row> aDay1Items = aDay1.getList(aDay1.fieldIndex("items"));
    assertEquals(aDay1Items.size(), 2);
    // sort_key ascending: 09:00 before 10:00, as epoch seconds
    assertEquals(aDay1Items.get(0).getLong(0), DAY1_UTC + 9 * 3600);
    assertEquals(aDay1Items.get(0).getString(1), "a-early");
    assertEquals(aDay1Items.get(1).getLong(0), DAY1_UTC + 10 * 3600);
    assertEquals(aDay1Items.get(1).getString(1), "a-late");
    assertNull(aDay1.getJavaMap(aDay1.fieldIndex("available_dates")));

    Row aDay2 = byKey.get("A#2024-01-02");
    assertEquals(aDay2.getList(aDay2.fieldIndex("items")).size(), 1);

    Row bDay1 = byKey.get("B#2024-01-01");
    assertEquals(bDay1.getList(bDay1.fieldIndex("items")).size(), 1);
    assertEquals(((Row) bDay1.getList(bDay1.fieldIndex("items")).get(0)).getString(1), "b-only");

    // --- Manifest rows ---
    Row aManifest = byKey.get("A");
    assertNull(aManifest.getList(aManifest.fieldIndex("items")));
    Map<Object, Object> aDates = aManifest.getJavaMap(aManifest.fieldIndex("available_dates"));
    assertEquals(aDates.size(), 2);
    assertEquals(aDates.get("2024-01-01"), 2);
    assertEquals(aDates.get("2024-01-02"), 1);

    Row bManifest = byKey.get("B");
    Map<Object, Object> bDates = bManifest.getJavaMap(bManifest.fieldIndex("available_dates"));
    assertEquals(bDates.size(), 1);
    assertEquals(bDates.get("2024-01-01"), 1);

    // No rows for filtered inputs
    assertTrue(byKey.keySet().stream().noneMatch(k -> k.startsWith("C")), "null-sort-key row must be filtered");
  }

  private static Timestamp tsAt(long dayStartEpochSeconds, int hourUtc) {
    return new Timestamp((dayStartEpochSeconds + hourUtc * 3600L) * 1000L);
  }
}
