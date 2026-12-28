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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.hive.metastore.HopsLocationResolver;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rewrites the locations already stored in the metastore database to the form
 * {@link HopsLocationResolver} stores new ones in.
 *
 * <p>Safe to repeat and to resume after a failure: every batch is committed, and converted rows are
 * no longer selected. A metastore of a version without {@link HopsLocationResolver#toClient} must
 * not serve the converted rows.
 */
public class HopsLocationMigrator {
  private static final Logger LOG = LoggerFactory.getLogger(HopsLocationMigrator.class);
  // RonDB fails a transaction that changes more than MaxDMLOperationsPerTransaction rows, 32768 by default.
  private static final int DEFAULT_BATCH_SIZE = 10000;

  private final Connection connection;
  private final HopsLocationResolver resolver;
  private final int batchSize;

  public HopsLocationMigrator(Connection connection, HopsLocationResolver resolver) {
    this(connection, resolver, DEFAULT_BATCH_SIZE);
  }

  HopsLocationMigrator(Connection connection, HopsLocationResolver resolver, int batchSize) {
    this.connection = connection;
    this.resolver = resolver;
    this.batchSize = batchSize;
  }

  /**
   * @return the number of locations converted
   */
  public long migrate() throws SQLException, MetaException {
    connection.setAutoCommit(false);
    long converted = convert("SDS", "SD_ID", "LOCATION", null);
    converted += convert("DBS", "DB_ID", "DB_LOCATION_URI", null);
    converted += convert("DBS", "DB_ID", "DB_MANAGED_LOCATION_URI", null);
    converted += convert("CTLGS", "CTLG_ID", "LOCATION_URI", null);
    converted += convert("SERDE_PARAMS", "SERDE_ID", "PARAM_VALUE",
        "PARAM_KEY = '" + HopsLocationResolver.SERDE_PATH + "'");
    return converted;
  }

  private long convert(String table, String idColumn, String column, String condition)
      throws SQLException, MetaException {
    String filter = (condition == null ? "" : condition + " AND ")
        + "(" + column + " LIKE 'hopsfs://_%' OR " + column + " LIKE 'hdfs://_%')"
        + " AND " + column + " NOT LIKE 'hopsfs:///%' AND " + column + " NOT LIKE 'hdfs:///%'";
    String select = "SELECT " + idColumn + ", " + column + " FROM " + table
        + " WHERE " + idColumn + " > ? AND " + filter + " ORDER BY " + idColumn;
    long converted = 0;
    long lastId = -1;
    int rows;
    do {
      long firstId = lastId;
      rows = 0;
      Set<String> prefixes = new HashSet<>();
      try (PreparedStatement statement = connection.prepareStatement(select)) {
        statement.setMaxRows(batchSize);
        statement.setLong(1, firstId);
        try (ResultSet resultSet = statement.executeQuery()) {
          while (resultSet.next()) {
            rows++;
            lastId = resultSet.getLong(1);
            String location = resultSet.getString(2);
            if (!location.equals(resolver.removeOwnAuthority(location))) {
              prefixes.add(location.substring(0, location.indexOf('/', location.indexOf("://") + 3)));
            }
          }
        }
      }
      for (String prefix : prefixes) {
        int updated = removeAuthority(table, idColumn, column, condition, prefix, firstId, lastId);
        LOG.info("Removed the authority of {} from {} rows of {}.{}", prefix, updated, table, column);
        converted += updated;
      }
      connection.commit();
    } while (rows == batchSize);
    return converted;
  }

  private int removeAuthority(String table, String idColumn, String column, String condition, String prefix,
      long firstId, long lastId) throws SQLException {
    String update = "UPDATE " + table + " SET " + column + " = {fn CONCAT(?, SUBSTR(" + column + ", "
        + (prefix.length() + 1) + "))} WHERE " + idColumn + " > ? AND " + idColumn + " <= ? AND "
        + (condition == null ? "" : condition + " AND ") + column + " LIKE ? ESCAPE '!'";
    try (PreparedStatement statement = connection.prepareStatement(update)) {
      statement.setString(1, prefix.substring(0, prefix.indexOf("://") + 3));
      statement.setLong(2, firstId);
      statement.setLong(3, lastId);
      statement.setString(4, prefix.replace("!", "!!").replace("_", "!_").replace("%", "!%") + "/%");
      return statement.executeUpdate();
    }
  }
}
