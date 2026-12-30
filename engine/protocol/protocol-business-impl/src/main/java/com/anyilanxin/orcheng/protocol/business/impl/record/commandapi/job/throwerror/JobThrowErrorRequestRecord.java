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

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.VARIABLES;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapArray;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMap;
import static com.anyilanxin.orcheng.structpack.util.DocumentUtil.convertToMsgPack;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.job.throwerror.JobThrowErrorRequestRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.DocumentProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.Map;
import org.agrona.DirectBuffer;

/**
 * Job 抛出业务错误请求 Record。
 *
 * @author zxuanhong
 * @since 2026.12
 */
@AutoDeclareProperties
public class JobThrowErrorRequestRecord extends UnifiedRecordValue<JobThrowErrorRequestRecord>
    implements JobThrowErrorRequestRecordValue {
  private final LongProperty jobIdProp = new LongProperty(1, "JOB_ID");
  private final StringProperty errorCodeProp = new StringProperty(2, "ERROR_CODE", "");
  private final StringProperty errorMessageProp = new StringProperty(3, "ERROR_MESSAGE", "");
  private final DocumentProperty variablesProperty = new DocumentProperty(4, VARIABLES);

  public JobThrowErrorRequestRecord() {
    super(4);
    declareProperty(jobIdProp)
        .declareProperty(errorCodeProp)
        .declareProperty(errorMessageProp)
        .declareProperty(variablesProperty);
  }

  public long getJobId() {
    return jobIdProp.getValue();
  }

  @Override
  public JobThrowErrorRequestRecord setJobId(final long jobId) {
    jobIdProp.setValue(jobId);
    return this;
  }

  public String getErrorCode() {
    return bufferAsString(errorCodeProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getErrorCodeBuffer() {
    return errorCodeProp.getValue();
  }

  @Override
  public JobThrowErrorRequestRecord setErrorCode(final String errorCode) {
    errorCodeProp.setValue(wrapString(errorCode));
    return this;
  }

  @Override
  public JobThrowErrorRequestRecord setErrorCode(final DirectBuffer errorCode) {
    errorCodeProp.setValue(errorCode);
    return this;
  }

  public String getErrorMessage() {
    return bufferAsString(errorMessageProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getErrorMessageBuffer() {
    return errorMessageProp.getValue();
  }

  @Override
  public JobThrowErrorRequestRecord setErrorMessage(final String errorMessage) {
    errorMessageProp.setValue(wrapString(errorMessage));
    return this;
  }

  @Override
  public JobThrowErrorRequestRecord setErrorMessage(final DirectBuffer errorMessage) {
    errorMessageProp.setValue(errorMessage);
    return this;
  }

  public Map<String, Object> getVariables() {
    return convertToMap(variablesProperty.getValue());
  }

  @JsonIgnore
  public DirectBuffer getVariablesBuffer() {
    return variablesProperty.getValue();
  }

  @Override
  public JobThrowErrorRequestRecord setVariables(final Map<String, Object> variables) {
    variablesProperty.setValue(wrapArray(convertToMsgPack(variables)));
    return this;
  }

  @Override
  public JobThrowErrorRequestRecord setVariables(final DirectBuffer variables) {
    variablesProperty.setValue(variables);
    return this;
  }
}
