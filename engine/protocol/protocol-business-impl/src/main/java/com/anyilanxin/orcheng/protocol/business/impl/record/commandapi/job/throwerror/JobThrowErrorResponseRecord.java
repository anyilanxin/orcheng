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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.throwerror;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.job.throwerror.JobThrowErrorResponseRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.LongProperty;

/**
 * Job 抛出业务错误响应 Record。
 *
 * @author zxuanhong
 * @since 2026.12
 */
@AutoDeclareProperties
public class JobThrowErrorResponseRecord extends UnifiedRecordValue<JobThrowErrorResponseRecord>
    implements JobThrowErrorResponseRecordValue {
  private final LongProperty jobIdProp = new LongProperty(1, "JOB_ID", -1);

  public JobThrowErrorResponseRecord() {
    super(1);
    declareProperty(jobIdProp);
  }

  public long getJobId() {
    return jobIdProp.getValue();
  }

  public JobThrowErrorResponseRecord setJobId(final long jobId) {
    jobIdProp.setValue(jobId);
    return this;
  }
}
