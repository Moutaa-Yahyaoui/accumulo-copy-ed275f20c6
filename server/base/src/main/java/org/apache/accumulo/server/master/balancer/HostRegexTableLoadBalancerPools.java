/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.accumulo.server.master.balancer;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.regex.Pattern;

import org.apache.accumulo.core.master.thrift.TabletServerStatus;
import org.apache.accumulo.server.master.state.TServerInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages the grouping of tablet servers into pools for the {@link HostRegexTableLoadBalancer}.
 */
class HostRegexTableLoadBalancerPools {

  private static final Logger LOG = LoggerFactory.getLogger(HostRegexTableLoadBalancerPools.class);
  public static final String DEFAULT_POOL = "HostTableLoadBalancer.ALL";

  public interface HostResolver {
    String getNameFromIp(String hostIp) throws UnknownHostException;
  }

  private final HostResolver hostResolver;

  public HostRegexTableLoadBalancerPools(HostResolver hostResolver) {
    this.hostResolver = hostResolver;
  }

  public synchronized Map<String,SortedMap<TServerInstance,TabletServerStatus>> splitCurrentByRegex(
      SortedMap<TServerInstance,TabletServerStatus> current,
      HostRegexTableLoadBalancerConfiguration conf) {
    LOG.debug("Performing pool recheck - regrouping tablet servers based on regular expressions");
    Map<String,SortedMap<TServerInstance,TabletServerStatus>> newPools = new HashMap<>();
    for (Entry<TServerInstance,TabletServerStatus> e : current.entrySet()) {
      List<String> poolNames = getPoolNamesForHost(e.getKey().host(), conf);
      for (String pool : poolNames) {
        SortedMap<TServerInstance,TabletServerStatus> np = newPools.get(pool);
        if (np == null) {
          np = new TreeMap<>(current.comparator());
          newPools.put(pool, np);
        }
        np.put(e.getKey(), e.getValue());
      }
    }

    if (newPools.get(DEFAULT_POOL) == null) {
      LOG.warn("Default pool is empty; assigning all tablet servers to the default pool");
      SortedMap<TServerInstance,TabletServerStatus> dp = new TreeMap<>(current.comparator());
      dp.putAll(current);
      newPools.put(DEFAULT_POOL, dp);
    }

    if (LOG.isTraceEnabled()) {
      LOG.trace("Pool to TabletServer mapping:");
      for (Entry<String,SortedMap<TServerInstance,TabletServerStatus>> e : newPools.entrySet()) {
        LOG.trace("\tpool: {} -> tservers: {}", e.getKey(), e.getValue().keySet());
      }
    }
    return newPools;
  }

  public List<String> getPoolNamesForHost(String host,
      HostRegexTableLoadBalancerConfiguration conf) {
    String test = host;
    if (!conf.isIpBasedRegex()) {
      try {
        test = hostResolver.getNameFromIp(host);
      } catch (UnknownHostException e1) {
        LOG.error("Unable to determine host name for IP: " + host + ", setting to default pool",
            e1);
        return Collections.singletonList(DEFAULT_POOL);
      }
    }
    List<String> pools = new ArrayList<>();
    for (Entry<String,Pattern> e : conf.getPoolNameToRegexPattern().entrySet()) {
      if (e.getValue().matcher(test).matches()) {
        pools.add(e.getKey());
      }
    }
    if (pools.size() == 0) {
      pools.add(DEFAULT_POOL);
    }
    return pools;
  }

  public String getPoolNameForTable(String tableName,
      HostRegexTableLoadBalancerConfiguration conf) {
    if (tableName == null) {
      return DEFAULT_POOL;
    }
    return conf.getPoolNameToRegexPattern().containsKey(tableName) ? tableName : DEFAULT_POOL;
  }
}
