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
package org.apache.hadoop.hive.metastore;

import com.google.common.base.Strings;
import com.google.common.net.InetAddresses;
import java.io.Closeable;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;

/**
 * Translates HopsFS locations between the form the metastore database stores and the form clients
 * receive.
 *
 * <p>Locations on this installation's own HopsFS are stored without an authority
 * ({@code hopsfs:///apps/...}), so a database restored in another region stays valid there. Clients
 * always receive the authority of {@link ConfVars#WAREHOUSE}, with its consul name resolved through
 * service discovery when that is enabled.
 *
 * <p>An authority is this installation's own when it is the warehouse authority, the same consul
 * service under another consul domain, or an address service discovery resolves the warehouse host
 * to. Only {@code hopsfs} and {@code hdfs} locations are ever changed.
 *
 * <p>A failing service discovery lookup fails the metadata operation.
 */
public class HopsLocationResolver implements Closeable {
  /** Serde parameter in which Spark keeps the location of a datasource table. */
  public static final String SERDE_PATH = "path";

  private static final Pattern QUALIFIED = Pattern.compile("(hopsfs|hdfs)://([^/]+)(/.*)?", Pattern.DOTALL);
  // Hadoop's Path prints an empty authority as hopsfs:/path.
  private static final Pattern UNQUALIFIED = Pattern.compile("(hopsfs|hdfs):(?://)?(/(?!/).*)", Pattern.DOTALL);
  private static final String CONSUL_SERVICE = ".service.";

  private final CachedServiceDiscoveryResolver serviceDiscoveryClient;
  private final String whAuthority;
  private final boolean enforceAuthority;

  public HopsLocationResolver(Configuration conf) {
    this.enforceAuthority = MetastoreConf.getBoolVar(conf, ConfVars.ENFORCE_WAREHOUSE_AUTHORITY);
    Matcher warehouse = QUALIFIED.matcher(Strings.nullToEmpty(MetastoreConf.getVar(conf, ConfVars.WAREHOUSE)));
    this.whAuthority = warehouse.matches() ? warehouse.group(2) : null;
    this.serviceDiscoveryClient = new CachedServiceDiscoveryResolver(conf);
  }

  /**
   * Returns the location in the form to store. When {@link ConfVars#ENFORCE_WAREHOUSE_AUTHORITY} is
   * on, every HopsFS authority counts as this installation's own.
   */
  public String toStored(String location) throws MetaException {
    return removeOwnAuthority(enforceWarehouseAuthority(location));
  }

  /**
   * Returns the location as it should be handed to a client.
   */
  public String toClient(String location) throws MetaException {
    return resolveHost(qualify(location));
  }

  /**
   * Resolves the consul service name in a location through service discovery.
   */
  public String resolveHost(String location) throws MetaException {
    if (Strings.isNullOrEmpty(location)) {
      return location;
    }
    return serviceDiscoveryClient.resolveLocationURI(location);
  }

  /**
   * Same as {@link #toClient(String)}, keeping the consul service name.
   */
  public String qualify(String location) {
    return enforceWarehouseAuthority(addOwnAuthority(location));
  }

  /**
   * Removes the authority of a location on this installation's own HopsFS. Any other location is
   * returned unchanged.
   */
  public String removeOwnAuthority(String location) throws MetaException {
    if (whAuthority == null || location == null) {
      return location;
    }
    Matcher matcher = QUALIFIED.matcher(location);
    if (!matcher.matches() || matcher.group(3) == null || !isOwn(matcher.group(2))) {
      return location;
    }
    return matcher.group(1) + "://" + matcher.group(3);
  }

  /**
   * Adds the warehouse authority to a HopsFS location stored without one. Any other location is
   * returned unchanged.
   */
  public String addOwnAuthority(String location) {
    if (whAuthority == null || location == null) {
      return location;
    }
    Matcher matcher = UNQUALIFIED.matcher(location);
    return matcher.matches() ? matcher.group(1) + "://" + whAuthority + matcher.group(2) : location;
  }

  /**
   * Returns the serde parameters in the form to store, copied only when they change.
   */
  public Map<String, String> toStoredSerdeParameters(Map<String, String> parameters) throws MetaException {
    return withPath(parameters, removeOwnAuthority(pathOf(parameters)));
  }

  /**
   * Returns the serde parameters as they should be handed to a client, copied only when they change.
   */
  public Map<String, String> toClientSerdeParameters(Map<String, String> parameters) {
    return withPath(parameters, addOwnAuthority(pathOf(parameters)));
  }

  private static String pathOf(Map<String, String> parameters) {
    return parameters == null ? null : parameters.get(SERDE_PATH);
  }

  private static Map<String, String> withPath(Map<String, String> parameters, String path) {
    if (path == null || path.equals(parameters.get(SERDE_PATH))) {
      return parameters;
    }
    Map<String, String> changed = new HashMap<>(parameters);
    changed.put(SERDE_PATH, path);
    return changed;
  }

  private String enforceWarehouseAuthority(String location) {
    if (!enforceAuthority || whAuthority == null || location == null) {
      return location;
    }
    Matcher matcher = QUALIFIED.matcher(location);
    if (!matcher.matches() || matcher.group(2).equals(whAuthority)) {
      return location;
    }
    return matcher.group(1) + "://" + whAuthority + Strings.nullToEmpty(matcher.group(3));
  }

  private boolean isOwn(String authority) throws MetaException {
    if (authority.equals(whAuthority)) {
      return true;
    }
    if (!portOf(authority).equals(portOf(whAuthority))) {
      return false;
    }
    String host = hostOf(authority);
    int service = whAuthority.indexOf(CONSUL_SERVICE);
    if (service > 0 && host.startsWith(whAuthority.substring(0, service + CONSUL_SERVICE.length()))) {
      return true;
    }
    return InetAddresses.isInetAddress(host) && serviceDiscoveryClient.resolvesTo(hostOf(whAuthority), host);
  }

  private static String hostOf(String authority) {
    int colon = authority.lastIndexOf(':');
    return colon < 0 ? authority : authority.substring(0, colon);
  }

  private static String portOf(String authority) {
    int colon = authority.lastIndexOf(':');
    return colon < 0 ? "" : authority.substring(colon + 1);
  }

  @Override
  public void close() {
    serviceDiscoveryClient.close();
  }
}
