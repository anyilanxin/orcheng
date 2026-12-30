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
package com.anyilanxin.orcheng.engine.query.business.secret;

import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.store.business.BusinessRepository;

/**
 * 密钥取值查询处理器（任意分区可执行——密钥行经分发落全分区本地库，消费方随机路由分摊读负载）： 墓碑行与不存在都回 found=false（消费方回 null 走 provider
 * 链下一环），不抛 NOT_FOUND——取值是高频热路径，未命中是正常态。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class SecretGetProcessor implements QueryProcessor<SecretGetQueryVo> {

  @Override
  public String type() {
    return QueryTypes.SECRET_GET;
  }

  @Override
  public Class<SecretGetQueryVo> requestType() {
    return SecretGetQueryVo.class;
  }

  @Override
  public Object process(final BusinessRepository repository, final SecretGetQueryVo query) {
    // 返回的是仓储复用缓冲：字段提取在本调用内完成
    return repository
        .secretRepository()
        .getLiveSecret(query.tenantId(), query.secretName())
        .map(
            secret ->
                (Object)
                    new SecretGetVo(
                        true,
                        query.secretName(),
                        secret.getSecretValue(),
                        secret.getSecretVersion()))
        .orElseGet(() -> new SecretGetVo(false, query.secretName(), "", 0));
  }
}
