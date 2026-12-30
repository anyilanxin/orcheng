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

import com.anyilanxin.orcheng.engine.query.QueryLimits;
import com.anyilanxin.orcheng.engine.query.QueryProcessor;
import com.anyilanxin.orcheng.engine.query.QueryTypes;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import java.util.List;

/**
 * 密钥列表查询处理器（任意分区可执行——密钥行经分发落全分区本地库，消费方随机路由）： 租户内名字字典序 cursor 续扫；行不含密钥值（值在仓储层投影即被截断，列表契约的结构性保证）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class SecretListProcessor implements QueryProcessor<SecretListQueryVo> {

  @Override
  public String type() {
    return QueryTypes.SECRET_LIST;
  }

  @Override
  public Class<SecretListQueryVo> requestType() {
    return SecretListQueryVo.class;
  }

  @Override
  public Object process(final BusinessRepository repository, final SecretListQueryVo query) {
    final int limit = QueryLimits.normalize(query.limit());
    final var page =
        repository.secretRepository().listSecrets(query.tenantId(), query.afterSecretName(), limit);
    final List<SecretListVo.Row> rows =
        page.rows().stream()
            .map(
                row ->
                    new SecretListVo.Row(row.secretName(), row.secretVersion(), row.updateTime()))
            .toList();
    return new SecretListVo(rows, page.nextCursor());
  }
}
