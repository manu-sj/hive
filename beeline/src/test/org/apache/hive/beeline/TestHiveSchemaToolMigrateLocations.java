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
package org.apache.hive.beeline;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.sql.Connection;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaException;
import org.junit.Test;

public class TestHiveSchemaToolMigrateLocations {

  @Test
  public void testDryRunIsRefusedBeforeConnecting() throws Exception {
    HiveSchemaTool schemaTool = new HiveSchemaTool("/unused", new HiveConf(), "mysql", null) {
      @Override
      Connection getConnectionToMetastore(boolean printInfo) {
        throw new AssertionError("connected to the metastore database");
      }
    };
    schemaTool.setDryRun(true);

    try {
      schemaTool.migrateLocations();
      fail("a dry run was accepted");
    } catch (HiveMetaException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("no dry run"));
    }
  }
}
