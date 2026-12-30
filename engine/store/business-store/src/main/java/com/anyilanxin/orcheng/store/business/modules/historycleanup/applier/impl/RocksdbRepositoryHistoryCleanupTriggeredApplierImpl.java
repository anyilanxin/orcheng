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
package com.anyilanxin.orcheng.store.business.modules.historycleanup.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.historycleanup.HistoryCleanupRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.historycleanup.HistoryCleanupLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.historyarchive.MutableHistoryArchiveRepository;
import com.anyilanxin.orcheng.store.business.modules.historycleanup.MutableHistoryCleanupRepository;
import com.anyilanxin.orcheng.store.business.modules.historycleanup.applier.RepositoryHistoryCleanupApplier;

/**
 * 历史清理触发事件应用器。
 *
 * <p>到期双动作：事件照常外发通知业务侧清业务库（事件导出链不变），本应用器同时删除引擎侧归档行（摘要 + 全部明细） 与清理记录本身—— TTL 一处配置管引擎归档与业务库历史两端。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class RocksdbRepositoryHistoryCleanupTriggeredApplierImpl
    implements RepositoryHistoryCleanupApplier<HistoryCleanupRecord> {
  private final MutableHistoryCleanupRepository historyCleanup;
  private final MutableHistoryArchiveRepository historyArchive;

  public RocksdbRepositoryHistoryCleanupTriggeredApplierImpl(final BusinessRepository repository) {
    historyCleanup = repository.historyCleanupRepository();
    historyArchive = repository.historyArchiveRepository();
  }

  @Override
  public HistoryCleanupLifeCycle valueState() {
    return HistoryCleanupLifeCycle.TRIGGERED;
  }

  @Override
  public void applyState(final long key, final HistoryCleanupRecord recordValue) {
    // 归档行删除幂等（归档不存在时空转无害）；系统到期触发与用户手动触发共用本应用器
    historyArchive.deleteByInstance(recordValue.getProcessInstanceId());
    // 仅存在挂起的 TTL 定时记录（dueDate > 0）时删除清理记录与到期索引，避免无记录手动清理写入多余墓碑
    if (recordValue.getDueDate() > 0) {
      historyCleanup.delete(key, recordValue);
    }
  }
}
