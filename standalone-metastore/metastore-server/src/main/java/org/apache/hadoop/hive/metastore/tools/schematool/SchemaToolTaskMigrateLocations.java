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
package org.apache.hadoop.hive.metastore.tools.schematool;

import java.sql.Connection;
import java.sql.SQLException;

import org.apache.hadoop.hive.metastore.HiveMetaException;
import org.apache.hadoop.hive.metastore.HopsLocationResolver;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.tools.HopsLocationMigrator;

/** Removes the authority from the stored locations on this installation's own HopsFS. */
class SchemaToolTaskMigrateLocations extends SchemaToolTask {
  @Override
  void setCommandLineArguments(SchemaToolCommandLine cl) {
    // do nothing
  }

  @Override
  void execute() throws HiveMetaException {
    if (schemaTool.isDryRun()) {
      throw new HiveMetaException("-migrateLocations has no dry run, nothing was changed");
    }
    try (Connection conn = schemaTool.getConnectionToMetastore(true);
        HopsLocationResolver resolver = new HopsLocationResolver(schemaTool.getConf())) {
      System.out.println("Converted " + new HopsLocationMigrator(conn, resolver).migrate() + " locations");
    } catch (SQLException | MetaException e) {
      throw new HiveMetaException("Location migration FAILED!", e);
    }
  }
}
