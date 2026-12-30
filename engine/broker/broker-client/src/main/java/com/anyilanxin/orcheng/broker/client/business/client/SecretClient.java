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
