/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.sink.rdbms.handler;

import static com.anyilanxin.orcheng.sink.rdbms.mapper.Tables.JOB;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobBatchLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobBatchRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.job.JobState;
import com.anyilanxin.orcheng.sink.rdbms.model.JobDbModel;
import com.anyilanxin.orcheng.sink.rdbms.write.ChangeBuffer;
import com.anyilanxin.orcheng.sink.rdbms.write.RowChange;
import java.sql.Timestamp;
import java.util.List;

/**
 * 任务批激活（JobBatch）：将 {@code JOB_BATCH.ACTIVATED} 中被激活的每个 job 投影到 {@code KP_JOB}， 仅局部更新 {@code
 * state}、{@code lock_owner} 与 {@code lock_expire_time}，不覆盖任务的其他既有字段（R2-P1-60）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class JobBatchRecordHandler implements RecordModelHandler {

  @Override
  public ValueType valueType() {
    return ValueType.JOB_BATCH;
  }

  @Override
  public boolean accepts(final ValueLifeCycle lifecycle) {
    return lifecycle == JobBatchLifeCycle.ACTIVATED;
  }

  @Override
  public void transition(final BusinessEventRecord<?> record, final ChangeBuffer buffer) {
    final JobBatchRecordValue value = (JobBatchRecordValue) record.getValue();
    final List<Long> jobKeys = value.getJobKeys();
    if (jobKeys == null || jobKeys.isEmpty()) {
      return;
    }
    final String lockOwner = value.getWorker();
    final Timestamp lockExpireTime = RecordModelHandler.at(value.getTimeout());
    for (final Long jobId : jobKeys) {
      if (jobId == null || jobId <= 0) {
        continue;
      }
      final var model = new JobDbModel();
      model.setJobId(jobId);
      model.setState(JobState.ACTIVE.name());
      model.setLockOwner(lockOwner);
      model.setLockExpireTime(lockExpireTime);
      model.setActivationOnly(true);
      buffer.offer(RowChange.update(JOB, List.of(jobId), model));
    }
  }
}
