/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.broker.client.business.client;

import com.anyilanxin.orcheng.broker.client.business.commandapi.secret.request.SecretDeleteRequest;
import com.anyilanxin.orcheng.broker.client.business.commandapi.secret.request.SecretDeployRequest;
import com.anyilanxin.orcheng.broker.client.core.BrokerResponse;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.delete.SecretDeleteResponseRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployResponseRecord;
import java.util.concurrent.CompletableFuture;

/**
 * 密钥域命令客户端（读写经 DISTRIBUTE_PARTITION 单写入口，取值/列表走 query 通道不经本客户端）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface SecretClient {

  /** 部署密钥（同名重新部署即轮换，版本递增） */
  CompletableFuture<BrokerResponse<SecretDeployResponseRecord>> deploySecret(
      SecretDeployRequest request);

  /** 删除密钥（墓碑落库，迟到旧部署不复活） */
  CompletableFuture<BrokerResponse<SecretDeleteResponseRecord>> deleteSecret(
      SecretDeleteRequest request);
}
