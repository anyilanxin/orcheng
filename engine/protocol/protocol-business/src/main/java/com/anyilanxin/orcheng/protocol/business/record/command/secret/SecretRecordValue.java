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
package com.anyilanxin.orcheng.protocol.business.record.command.secret;

import com.anyilanxin.orcheng.protocol.common.RecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import org.agrona.DirectBuffer;

/**
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface SecretRecordValue extends TenantOwned, RecordValue {

  /** 密钥全局 id（全局分片标识符生成，兼作分发收敛序） */
  long getSecretId();

  /** 密钥名（租户内唯一） */
  String getSecretName();

  DirectBuffer getSecretNameBuffer();

  /** 密钥值 */
  String getSecretValue();

  DirectBuffer getSecretValueBuffer();

  /** 版本（同名重新部署递增，随部署记录由源分区生成） */
  int getSecretVersion();

  /** 更新时间（毫秒） */
  long getUpdateTime();
}
