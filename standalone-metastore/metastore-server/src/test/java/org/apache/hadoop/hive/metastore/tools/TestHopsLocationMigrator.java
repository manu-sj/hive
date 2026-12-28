/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hive.metastore.tools;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HopsLocationResolver;
import org.apache.hadoop.hive.metastore.annotation.MetastoreUnitTest;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import static org.junit.Assert.assertEquals;

@Category(MetastoreUnitTest.class)
public class TestHopsLocationMigrator {
  private static final String DATABASE = "jdbc:derby:memory:location_migrator";
  private static final String OWN = "hopsfs://rpc.namenode.service.site-a.consul:8020";
  private static final String OTHER_DOMAIN = "hopsfs://rpc.namenode.service.site-b.consul:8020";

  private Connection connection;

  @Before
  public void setUp() throws SQLException {
    connection = DriverManager.getConnection(DATABASE + ";create=true");
    try (Statement statement = connection.createStatement()) {
      statement.execute("CREATE TABLE SDS (SD_ID BIGINT PRIMARY KEY, LOCATION VARCHAR(4000))");
      statement.execute("CREATE TABLE SERDE_PARAMS (SERDE_ID BIGINT, PARAM_KEY VARCHAR(256), PARAM_VALUE CLOB, "
          + "PRIMARY KEY (SERDE_ID, PARAM_KEY))");
      statement.execute("CREATE TABLE DBS (DB_ID BIGINT PRIMARY KEY, DB_LOCATION_URI VARCHAR(4000), "
          + "DB_MANAGED_LOCATION_URI VARCHAR(4000))");
      statement.execute("CREATE TABLE CTLGS (CTLG_ID BIGINT PRIMARY KEY, LOCATION_URI VARCHAR(4000))");
    }
  }

  @After
  public void tearDown() throws SQLException {
    connection.rollback();
    connection.close();
    try {
      DriverManager.getConnection(DATABASE + ";drop=true");
    } catch (SQLException e) {
      assertEquals("08006", e.getSQLState());
    }
  }

  private HopsLocationMigrator migrator(int batchSize) {
    Configuration conf = MetastoreConf.newMetastoreConf();
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE, OWN + "/apps/hive/warehouse");
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.ENFORCE_WAREHOUSE_AUTHORITY, true);
    return new HopsLocationMigrator(connection, new HopsLocationResolver(conf), batchSize);
  }

  private void execute(String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private List<String> column(String sql) throws SQLException {
    List<String> values = new ArrayList<>();
    try (Statement statement = connection.createStatement(); ResultSet resultSet = statement.executeQuery(sql)) {
      while (resultSet.next()) {
        values.add(resultSet.getString(1));
      }
    }
    return values;
  }

  @Test
  public void testOnlyOwnLocationsAreConverted() throws Exception {
    List<String> before = Arrays.asList(OWN + "/a", OTHER_DOMAIN + "/b/ds=1%2F2", "hdfs://other:8020/c",
        "hopsfs://10.0.0.5:8020/d", "s3a://bucket/e", null, "/bare", "hopsfs:///done",
        OWN.replace("8020", "80201") + "/f", OWN);
    for (int i = 0; i < before.size(); i++) {
      String value = before.get(i) == null ? "NULL" : "'" + before.get(i) + "'";
      execute("INSERT INTO SDS VALUES (" + (i + 1) + ", " + value + ")");
    }
    assertEquals(2, migrator(100).migrate());
    List<String> after = new ArrayList<>(before);
    after.set(0, "hopsfs:///a");
    after.set(1, "hopsfs:///b/ds=1%2F2");
    assertEquals(after, column("SELECT LOCATION FROM SDS ORDER BY SD_ID"));
    assertEquals("A second run finds nothing to convert", 0, migrator(100).migrate());
  }

  @Test
  public void testEveryBatchIsConverted() throws Exception {
    // Foreign rows stay selected, so they must not stop the batches after them. Ids have gaps.
    for (int i = 0; i < 25; i++) {
      execute("INSERT INTO SDS VALUES (" + (i * 7) + ", '" + (i < 12 ? "hdfs://other:8020" : OWN) + "/t')");
    }
    assertEquals(13, migrator(5).migrate());
    assertEquals(Collections.nCopies(13, "hopsfs:///t"),
        column("SELECT LOCATION FROM SDS WHERE LOCATION LIKE 'hopsfs%'"));
  }

  @Test
  public void testOnlyTheSerdePathIsConverted() throws Exception {
    execute("INSERT INTO SERDE_PARAMS VALUES (1, 'path', '" + OWN + "/t')");
    execute("INSERT INTO SERDE_PARAMS VALUES (1, 'other', '" + OWN + "/t')");
    assertEquals(1, migrator(10).migrate());
    assertEquals(Arrays.asList(OWN + "/t", "hopsfs:///t"),
        column("SELECT PARAM_VALUE FROM SERDE_PARAMS ORDER BY PARAM_KEY"));
  }

  @Test
  public void testDatabaseAndCatalogLocations() throws Exception {
    execute("INSERT INTO DBS VALUES (1, '" + OWN + "/db', '" + OWN + "/managed')");
    execute("INSERT INTO DBS VALUES (2, 's3a://bucket/db', NULL)");
    execute("INSERT INTO CTLGS VALUES (1, '" + OWN + "/warehouse')");
    assertEquals(3, migrator(10).migrate());
    assertEquals(Arrays.asList("hopsfs:///db", "s3a://bucket/db"),
        column("SELECT DB_LOCATION_URI FROM DBS ORDER BY DB_ID"));
    assertEquals(Arrays.asList("hopsfs:///managed", null),
        column("SELECT DB_MANAGED_LOCATION_URI FROM DBS ORDER BY DB_ID"));
    assertEquals(Arrays.asList("hopsfs:///warehouse"), column("SELECT LOCATION_URI FROM CTLGS"));
  }
}
