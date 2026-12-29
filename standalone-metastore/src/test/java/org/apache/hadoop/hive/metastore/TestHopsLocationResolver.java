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

import com.google.common.collect.ImmutableMap;
import com.logicalclocks.servicediscoverclient.ServiceDiscoveryClient;
import com.logicalclocks.servicediscoverclient.service.Service;
import com.logicalclocks.servicediscoverclient.service.ServiceQuery;
import io.hops.net.ServiceDiscoveryClientFactory;
import java.util.Map;
import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.annotation.MetastoreUnitTest;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.when;

@Category(MetastoreUnitTest.class)
public class TestHopsLocationResolver {
  private static final String WAREHOUSE = "hopsfs://rpc.namenode.service.site-a.consul:8020/apps/hive/warehouse";
  private static final String OWN = "hopsfs://rpc.namenode.service.site-a.consul:8020";

  private Configuration conf(boolean enforce, String warehouse) {
    Configuration conf = MetastoreConf.newMetastoreConf();
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE, warehouse);
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.ENFORCE_WAREHOUSE_AUTHORITY, enforce);
    return conf;
  }

  private HopsLocationResolver resolver(boolean enforce) {
    return new HopsLocationResolver(conf(enforce, WAREHOUSE));
  }

  private HopsLocationResolver resolverWithServiceDiscovery(boolean enforce, String... addresses) throws Exception {
    ServiceDiscoveryClient client = Mockito.mock(ServiceDiscoveryClient.class);
    when(client.getService(any(ServiceQuery.class))).thenAnswer(invocation -> Stream.of(addresses)
        .map(address -> Service.of("rpc.namenode.service.site-a.consul", address, 8020)));
    ServiceDiscoveryClientFactory.getInstance().setClient(client);
    Configuration conf = conf(enforce, WAREHOUSE);
    conf.setBoolean("hops.service-discovery.enabled", true);
    return new HopsLocationResolver(conf);
  }

  @After
  public void tearDown() {
    ServiceDiscoveryClientFactory.getInstance().setClient(null);
  }

  @Test
  public void testOwnLocationsAreStoredWithoutAuthority() throws Exception {
    HopsLocationResolver resolver = resolver(false);
    assertEquals("hopsfs:///data", resolver.toStored(OWN + "/data"));
    assertEquals("hdfs:///data", resolver.toStored("hdfs://rpc.namenode.service.site-a.consul:8020/data"));
    assertEquals("hopsfs:///data", resolver.toStored("hopsfs://rpc.namenode.service.site-b.consul:8020/data"));
    assertEquals("hopsfs:///data", resolver.toStored("hopsfs:///data"));
  }

  @Test
  public void testStoredLocationFollowsTheWarehouse() throws Exception {
    String stored = resolver(false).toStored(OWN + "/apps/t");
    HopsLocationResolver other = new HopsLocationResolver(
        conf(false, "hopsfs://rpc.namenode.service.site-b.consul:8020/apps/hive/warehouse"));
    assertEquals("hopsfs://rpc.namenode.service.site-b.consul:8020/apps/t", other.toClient(stored));
    assertEquals("hopsfs://rpc.namenode.service.site-b.consul:8020/apps/t", other.toClient("hopsfs:/apps/t"));
  }

  @Test
  public void testDefaultFileSystemIsOwn() throws Exception {
    Configuration conf = conf(false, WAREHOUSE);
    // An external HopsFS: the chart names the NameNode without the consul tag.
    conf.set("fs.defaultFS", "hdfs://namenode.service.site-a.consul:8020/");
    HopsLocationResolver resolver = new HopsLocationResolver(conf);
    for (String authority : new String[] {"namenode.service.site-a.consul:8020", "namenode.service.site-b.consul:8020",
        "rpc.namenode.service.site-b.consul:8020"}) {
      assertEquals("hopsfs:///data", resolver.toStored("hopsfs://" + authority + "/data"));
      assertEquals(ImmutableMap.of("path", "hdfs:///t"),
          resolver.toStoredSerdeParameters(ImmutableMap.of("path", "hdfs://" + authority + "/t")));
    }
    for (String location : new String[] {"hdfs://namenode.service.site-b.consul:9000/data", "hdfs://other:8020/data"}) {
      assertEquals(location, resolver.toStored(location));
    }

    conf.set("fs.defaultFS", "hdfs://namenode.hopsworks.svc.cluster.local:8020/");
    resolver = new HopsLocationResolver(conf);
    assertEquals("hdfs:///data", resolver.toStored("hdfs://namenode.hopsworks.svc.cluster.local:8020/data"));
    assertEquals("hdfs://namenode.other.svc.cluster.local:8020/data",
        resolver.toStored("hdfs://namenode.other.svc.cluster.local:8020/data"));
  }

  @Test
  public void testForeignLocationsAreLeftAloneByDefault() throws Exception {
    HopsLocationResolver resolver = resolver(false);
    for (String location : new String[] {"hdfs://other:8020/data",
        "hopsfs://rpc.namenode.service.site-a.consul:9000/data",
        "hopsfs://rpc.namenode2.service.site-a.consul:8020/data",
        "hopsfs://10.0.0.5:8020/data"}) {
      assertEquals(location, resolver.toStored(location));
      assertEquals(location, resolver.toClient(location));
    }
  }

  @Test
  public void testOtherStorageIsNeverChanged() throws Exception {
    for (boolean enforce : new boolean[] {false, true}) {
      HopsLocationResolver resolver = resolver(enforce);
      for (String location : new String[] {"s3a://bucket/data", "abfss://c@a.dfs.core.windows.net/data",
          "file:/tmp/data", "/apps/hive/warehouse/t", ""}) {
        assertEquals(location, resolver.toStored(location));
        assertEquals(location, resolver.toClient(location));
      }
      assertNull(resolver.toStored(null));
      assertNull(resolver.toClient(null));
    }
  }

  @Test
  public void testEnforcementClaimsEveryHopsFSAuthority() throws Exception {
    HopsLocationResolver resolver = resolver(true);
    assertEquals("hopsfs:///data", resolver.toStored("hopsfs://10.0.0.5:8020/data"));
    assertEquals(OWN + "/data", resolver.toClient("hopsfs://10.0.0.5:8020/data"));
    // Row conversion must not claim them: it cannot be undone.
    assertEquals("hopsfs://10.0.0.5:8020/data", resolver.removeOwnAuthority("hopsfs://10.0.0.5:8020/data"));
  }

  @Test
  public void testLocationsTheUriParserRejects() throws Exception {
    HopsLocationResolver resolver = resolver(true);
    assertEquals("hopsfs:///a b/ds=%2F$1", resolver.toStored(OWN + "/a b/ds=%2F$1"));
    assertEquals(OWN + "/a b/ds=%2F$1", resolver.toClient("hopsfs:///a b/ds=%2F$1"));
  }

  @Test
  public void testWarehouseWithoutAuthority() throws Exception {
    HopsLocationResolver resolver = new HopsLocationResolver(conf(true, "/apps/hive/warehouse"));
    assertEquals("hopsfs://nn:8020/data", resolver.toStored("hopsfs://nn:8020/data"));
    assertEquals("hopsfs:///data", resolver.toClient("hopsfs:///data"));
  }

  @Test
  public void testServiceDiscoveryAddressIsOwn() throws Exception {
    HopsLocationResolver resolver = resolverWithServiceDiscovery(false, "10.0.0.1", "10.0.0.2");
    assertEquals("hopsfs:///data", resolver.toStored("hopsfs://10.0.0.2:8020/data"));
    assertEquals("hopsfs://10.0.0.3:8020/data", resolver.toStored("hopsfs://10.0.0.3:8020/data"));
    assertEquals("hopsfs://10.0.0.1:8020/data", resolver.toClient("hopsfs:///data"));
    assertEquals(OWN + "/data", resolver.qualify("hopsfs:///data"));
  }

  @Test
  public void testSerdePath() throws Exception {
    HopsLocationResolver resolver = resolver(true);
    Map<String, String> parameters = ImmutableMap.of("path", OWN + "/t", "serialization.format", "1");
    Map<String, String> stored = resolver.toStoredSerdeParameters(parameters);
    assertEquals(ImmutableMap.of("path", "hopsfs:///t", "serialization.format", "1"), stored);
    assertEquals(parameters, resolver.toClientSerdeParameters(stored));

    Map<String, String> foreign = ImmutableMap.of("path", "hdfs://other:8020/t");
    assertSame(foreign, resolver.toStoredSerdeParameters(foreign));
    assertSame(foreign, resolver.toClientSerdeParameters(foreign));
    Map<String, String> none = ImmutableMap.of("serialization.format", "1");
    assertSame(none, resolver.toStoredSerdeParameters(none));
    assertNull(resolver.toStoredSerdeParameters(null));
  }
}
