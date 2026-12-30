/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.configuration.broker;

import com.anyilanxin.orcheng.configuration.ConfigurationLoggers;
import java.time.Duration;
import org.slf4j.Logger;
import org.springframework.util.unit.DataSize;

/**
 * 磁盘配置，定义磁盘使用监控与空闲空间阈值。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class DiskCfg implements ConfigurationEntry {

  private static final Logger LOG = ConfigurationLoggers.CONFIGURATION_LOGGER;

  private static final boolean DEFAULT_DISK_MONITORING_ENABLED = true;
  private static final DataSize DISABLED_DISK_FREESPACE = DataSize.ofBytes(0);
  private static final Duration DEFAULT_DISK_USAGE_MONITORING_DELAY = Duration.ofSeconds(1);
  private boolean enableMonitoring = DEFAULT_DISK_MONITORING_ENABLED;
  private Duration monitoringInterval = DEFAULT_DISK_USAGE_MONITORING_DELAY;
  private FreeSpaceCfg freeSpace = new FreeSpaceCfg();
  private DirectoryMonitoringCfg directoryMonitoring = new DirectoryMonitoringCfg();

  @Override
  public void init(final BrokerCfg globalConfig, final String brokerBase) {
    freeSpace.init(globalConfig, brokerBase);
    directoryMonitoring.init(globalConfig, brokerBase);

    if (!enableMonitoring) {
      LOG.info(
          "Disk usage monitoring is disabled, setting required freespace to {}",
          DISABLED_DISK_FREESPACE);
      freeSpace.setReplication(DISABLED_DISK_FREESPACE);
      freeSpace.setProcessing(DISABLED_DISK_FREESPACE);
    }
    if (!directoryMonitoring.isEnabled()) {
      LOG.info(
          "Disk directory monitoring is disabled: monitored directories will not be size-sampled"
              + " nor existence-checked (directory deletion will not stop the broker)");
    }
  }

  public boolean isEnableMonitoring() {
    return enableMonitoring;
  }

  public void setEnableMonitoring(final boolean enableMonitoring) {
    this.enableMonitoring = enableMonitoring;
  }

  public Duration getMonitoringInterval() {
    return monitoringInterval;
  }

  public void setMonitoringInterval(final Duration monitoringInterval) {
    this.monitoringInterval = monitoringInterval;
  }

  public FreeSpaceCfg getFreeSpace() {
    return freeSpace;
  }

  public void setFreeSpace(final FreeSpaceCfg freeSpace) {
    this.freeSpace = freeSpace;
  }

  public DirectoryMonitoringCfg getDirectoryMonitoring() {
    return directoryMonitoring;
  }

  public void setDirectoryMonitoring(final DirectoryMonitoringCfg directoryMonitoring) {
    this.directoryMonitoring = directoryMonitoring;
  }

  @Override
  public String toString() {
    return "DiskCfg{"
        + "enableMonitoring="
        + enableMonitoring
        + ", freeSpace="
        + freeSpace
        + ", directoryMonitoring="
        + directoryMonitoring
        + '}';
  }

  /** 数据目录监控配置：监听目录的占用统计周期与删除自停开关。 */
  public static class DirectoryMonitoringCfg implements ConfigurationEntry {

    private static final boolean DEFAULT_ENABLED = true;
    private static final Duration DEFAULT_INTERVAL = Duration.ofSeconds(30);

    private boolean enabled = DEFAULT_ENABLED;
    private Duration interval = DEFAULT_INTERVAL;

    @Override
    public void init(final BrokerCfg globalConfig, final String brokerBase) {
      if (interval == null || interval.compareTo(Duration.ofMillis(1)) < 0) {
        throw new IllegalArgumentException(
            "data.disk.directory-monitoring.interval must be at least 1ms: " + interval);
      }
    }

    public boolean isEnabled() {
      return enabled;
    }

    public void setEnabled(final boolean enabled) {
      this.enabled = enabled;
    }

    public Duration getInterval() {
      return interval;
    }

    public void setInterval(final Duration interval) {
      this.interval = interval;
    }

    @Override
    public String toString() {
      return "DirectoryMonitoringCfg{" + "enabled=" + enabled + ", interval=" + interval + '}';
    }
  }

  /** 空闲空间配置，定义处理与复制所需的最小空闲空间。 */
  public static class FreeSpaceCfg implements ConfigurationEntry {

    private static final DataSize DEFAULT_PROCESSING_FREESPACE = DataSize.ofGigabytes(2);
    private static final DataSize DEFAULT_REPLICATION_FREESPACE = DataSize.ofGigabytes(1);
    private DataSize processing = DEFAULT_PROCESSING_FREESPACE;
    private DataSize replication = DEFAULT_REPLICATION_FREESPACE;

    public DataSize getProcessing() {
      return processing;
    }

    public void setProcessing(final DataSize processing) {
      this.processing = processing;
    }

    public DataSize getReplication() {
      return replication;
    }

    public void setReplication(final DataSize replication) {
      this.replication = replication;
    }

    @Override
    public String toString() {
      return "FreeSpaceCfg{"
          + "processing='"
          + processing
          + '\''
          + ", replication='"
          + replication
          + '\''
          + '}';
    }
  }
}
