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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.job.throwerror;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.RequestRecordValue;
import com.anyilanxin.orcheng.structpack.JsonSerializable;
import java.util.Map;
import org.agrona.DirectBuffer;

/**
 * Job 抛出业务错误请求接口。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public interface JobThrowErrorRequestRecordValue extends RequestRecordValue, JsonSerializable {

  JobThrowErrorRequestRecordValue setJobId(long jobId);

  JobThrowErrorRequestRecordValue setErrorCode(String errorCode);

  JobThrowErrorRequestRecordValue setErrorCode(DirectBuffer errorCode);

  JobThrowErrorRequestRecordValue setErrorMessage(String errorMessage);

  JobThrowErrorRequestRecordValue setErrorMessage(DirectBuffer errorMessage);

  JobThrowErrorRequestRecordValue setVariables(Map<String, Object> variables);

  JobThrowErrorRequestRecordValue setVariables(DirectBuffer variables);
}
