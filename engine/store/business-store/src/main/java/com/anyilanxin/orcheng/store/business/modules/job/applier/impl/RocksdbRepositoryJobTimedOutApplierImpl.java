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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.store.business.modules.job.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.job.MutableJobRepository;
import com.anyilanxin.orcheng.store.business.modules.job.applier.RepositoryJobApplier;
import java.util.Optional;
import org.agrona.DirectBuffer;

/**
 * 超时事件落库：清除激活痕迹（deadline 索引、激活列族、lockOwner/dueDate）并回 READY 列族， 等待轮询/推送重新消费。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class RocksdbRepositoryJobTimedOutApplierImpl implements RepositoryJobApplier<JobRecord> {
  private static final DirectBuffer EMPTY_WORKER = new org.agrona.concurrent.UnsafeBuffer();
  private final MutableJobRepository job;

  public RocksdbRepositoryJobTimedOutApplierImpl(final BusinessRepository repository) {
    job = repository.jobRepository();
  }

  @Override
  public JobLifeCycle valueState() {
    return JobLifeCycle.TIMED_OUT;
  }

  @Override
  public void applyState(final long key, final JobRecord recordValue) {
    // 读取存储记录并拷贝，避免原地修改日志参数 recordValue；按旧 dueDate 摘除到期索引并回 READY，再清空激活字段持久化
    final Optional<JobRecord> existingOpt = job.query(key);
    if (existingOpt.isEmpty()) {
      return;
    }
    final JobRecord updated = existingOpt.get().copy();
    job.unActivated(key, updated);
    updated.setRetries(recordValue.getRetries());
    updated.setRetryBackOff(recordValue.getRetryBackOff());
    updated.setDeniedReason(recordValue.getDeniedReasonBuffer());
    updated.setLockOwner(EMPTY_WORKER);
    updated.setDueDate(-1);
    job.update(key, updated);
  }
}
