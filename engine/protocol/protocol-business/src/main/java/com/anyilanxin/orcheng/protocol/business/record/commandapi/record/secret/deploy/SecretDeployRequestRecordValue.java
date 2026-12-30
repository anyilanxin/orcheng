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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.deploy;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.RequestRecordValue;
import com.anyilanxin.orcheng.structpack.JsonSerializable;

/**
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface SecretDeployRequestRecordValue extends RequestRecordValue, JsonSerializable {

  SecretDeployRequestRecordValue setSecretName(final String secretName);

  SecretDeployRequestRecordValue setSecretValue(final String secretValue);

  SecretDeployRequestRecordValue setTenantId(final String tenantId);
}
