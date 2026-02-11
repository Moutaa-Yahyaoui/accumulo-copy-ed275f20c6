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

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.regex.Pattern;

import org.apache.accumulo.core.client.admin.TableOperations;
import org.apache.accumulo.core.conf.ConfigurationTypeHelper;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.server.conf.ServerConfiguration;
import org.apache.commons.lang.builder.ToStringBuilder;
import org.apache.commons.lang.builder.ToStringStyle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.collect.ImmutableMap;

/**
 * Configuration object for the {@link HostRegexTableLoadBalancer}.
 */
class HostRegexTableLoadBalancerConfiguration {

  private static final Logger LOG =
      LoggerFactory.getLogger(HostRegexTableLoadBalancerConfiguration.class);

  private static final String PROP_PREFIX = Property.TABLE_ARBITRARY_PROP_PREFIX.getKey();

  public static final String HOST_BALANCER_PREFIX = PROP_PREFIX + "balancer.host.regex.";
  public static final String HOST_BALANCER_OOB_CHECK_KEY =
      PROP_PREFIX + "balancer.host.regex.oob.period";
  private static final String HOST_BALANCER_OOB_DEFAULT = "5m";
  public static final String HOST_BALANCER_REGEX_USING_IPS_KEY =
      PROP_PREFIX + "balancer.host.regex.is.ip";
  public static final String HOST_BALANCER_REGEX_MAX_MIGRATIONS_KEY =
      PROP_PREFIX + "balancer.host.regex.concurrent.migrations";
  private static final int HOST_BALANCER_REGEX_MAX_MIGRATIONS_DEFAULT = 250;
  public static final String HOST_BALANCER_OUTSTANDING_MIGRATIONS_KEY =
      PROP_PREFIX + "balancer.host.regex.max.outstanding.migrations";
  private static final int DEFAULT_OUTSTANDING_MIGRATIONS = 0;

  private final long oobCheckMillis;
  private final boolean isIpBasedRegex;
  private final int maxTServerMigrations;
  private final int maxOutstandingMigrations;
  private final Map<String,Pattern> poolNameToRegexPattern;
  private final Map<TableId,String> tableIdToTableName;

  public HostRegexTableLoadBalancerConfiguration() {
    this.tableIdToTableName = Collections.emptyMap();
    this.poolNameToRegexPattern = Collections.emptyMap();
    this.oobCheckMillis = ConfigurationTypeHelper.getTimeInMillis(HOST_BALANCER_OOB_DEFAULT);
    this.isIpBasedRegex = false;
    this.maxTServerMigrations = HOST_BALANCER_REGEX_MAX_MIGRATIONS_DEFAULT;
    this.maxOutstandingMigrations = DEFAULT_OUTSTANDING_MIGRATIONS;
  }

  public HostRegexTableLoadBalancerConfiguration(ServerConfiguration conf, TableOperations tops) {
    Map<TableId,String> tableIdToTableNameBuilder = new HashMap<>();
    Map<String,Pattern> poolNameToRegexPatternBuilder = new HashMap<>();

    for (Entry<String,String> table : tops.tableIdMap().entrySet()) {
      TableId tableId = TableId.of(table.getValue());
      tableIdToTableNameBuilder.put(tableId, table.getKey());
      Map<String,String> customProps = conf.getTableConfiguration(tableId)
          .getAllPropertiesWithPrefix(Property.TABLE_ARBITRARY_PROP_PREFIX);
      if (customProps != null && customProps.size() > 0) {
        for (Entry<String,String> customProp : customProps.entrySet()) {
          if (customProp.getKey().startsWith(HOST_BALANCER_PREFIX)) {
            if (customProp.getKey().equals(HOST_BALANCER_OOB_CHECK_KEY)
                || customProp.getKey().equals(HOST_BALANCER_REGEX_USING_IPS_KEY)
                || customProp.getKey().equals(HOST_BALANCER_REGEX_MAX_MIGRATIONS_KEY)
                || customProp.getKey().equals(HOST_BALANCER_OUTSTANDING_MIGRATIONS_KEY)) {
              continue;
            }
            String tableName = customProp.getKey().substring(HOST_BALANCER_PREFIX.length());
            String regex = customProp.getValue();
            poolNameToRegexPatternBuilder.put(tableName, Pattern.compile(regex));
          }
        }
      }
    }

    this.tableIdToTableName = ImmutableMap.copyOf(tableIdToTableNameBuilder);
    this.poolNameToRegexPattern = ImmutableMap.copyOf(poolNameToRegexPatternBuilder);

    String oobProperty = conf.getSystemConfiguration().get(HOST_BALANCER_OOB_CHECK_KEY);
    if (oobProperty != null) {
      this.oobCheckMillis = ConfigurationTypeHelper.getTimeInMillis(oobProperty);
    } else {
      this.oobCheckMillis = ConfigurationTypeHelper.getTimeInMillis(HOST_BALANCER_OOB_DEFAULT);
    }
    String ipBased = conf.getSystemConfiguration().get(HOST_BALANCER_REGEX_USING_IPS_KEY);
    if (ipBased != null) {
      this.isIpBasedRegex = Boolean.parseBoolean(ipBased);
    } else {
      this.isIpBasedRegex = false;
    }
    String migrations = conf.getSystemConfiguration().get(HOST_BALANCER_REGEX_MAX_MIGRATIONS_KEY);
    if (migrations != null) {
      this.maxTServerMigrations = Integer.parseInt(migrations);
    } else {
      this.maxTServerMigrations = HOST_BALANCER_REGEX_MAX_MIGRATIONS_DEFAULT;
    }
    String outstanding =
        conf.getSystemConfiguration().get(HOST_BALANCER_OUTSTANDING_MIGRATIONS_KEY);
    if (outstanding != null) {
      this.maxOutstandingMigrations = Integer.parseInt(outstanding);
    } else {
      this.maxOutstandingMigrations = DEFAULT_OUTSTANDING_MIGRATIONS;
    }
    LOG.info("Configuration: {}", this);
  }

  public long getOobCheckMillis() {
    return oobCheckMillis;
  }

  public boolean isIpBasedRegex() {
    return isIpBasedRegex;
  }

  public int getMaxTServerMigrations() {
    return maxTServerMigrations;
  }

  public int getMaxOutstandingMigrations() {
    return maxOutstandingMigrations;
  }

  public Map<String,Pattern> getPoolNameToRegexPattern() {
    return poolNameToRegexPattern;
  }

  public Map<TableId,String> getTableIdToTableName() {
    return tableIdToTableName;
  }

  @Override
  public String toString() {
    ToStringBuilder buf = new ToStringBuilder(this, ToStringStyle.SHORT_PREFIX_STYLE);
    buf.append("\nTablet Out Of Bounds Check Interval", this.oobCheckMillis);
    buf.append("\nMax Tablet Server Migrations", this.maxTServerMigrations);
    buf.append("\nRegular Expressions use IPs", this.isIpBasedRegex);
    buf.append("\nPools", this.poolNameToRegexPattern);
    return buf.toString();
  }
}
