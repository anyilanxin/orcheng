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
package com.anyilanxin.orcheng.broker.client.business.commandapi.job.request;

import com.anyilanxin.orcheng.broker.client.business.commandapi.job.JobAbstractRequest;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.job.throwerror.JobThrowErrorRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.job.CommandApiJobValueLifeCycle;
import java.util.Map;
import org.agrona.DirectBuffer;

/**
 * Job 抛出业务错误请求。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public class JobThrowErrorRequest extends JobAbstractRequest<JobThrowErrorRequestRecord> {

  public JobThrowErrorRequest(final long jobId, final String errorCode) {
    super(CommandApiJobValueLifeCycle.THROW_ERROR_REQUEST, new JobThrowErrorRequestRecord());
    setKey(jobId);
    getValue().setJobId(jobId).setErrorCode(errorCode);
  }

  public JobThrowErrorRequest setErrorMessage(final String errorMessage) {
    getValue().setErrorMessage(errorMessage);
    return this;
  }

  public JobThrowErrorRequest setVariables(final Map<String, Object> variables) {
    getValue().setVariables(variables);
    return this;
  }

  public JobThrowErrorRequest setVariables(final DirectBuffer variables) {
    getValue().setVariables(variables);
    return this;
  }
}
