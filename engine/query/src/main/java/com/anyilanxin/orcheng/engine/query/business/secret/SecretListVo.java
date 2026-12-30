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

import com.anyilanxin.orcheng.engine.query.PagedResult;
import java.util.List;

/**
 * 密钥列表分页查询响应（硬规则：行不含密钥值——值在仓储层投影即被截断）。
 *
 * @param rows 当页行（名字与元数据）
 * @param nextCursor 末行密钥名，还有下一页时非空，否则 null
 * @author zxuanhong
 * @since 2026.12.1
 */
public record SecretListVo(List<Row> rows, String nextCursor) implements PagedResult {

  @Override
  public boolean isEmpty() {
    return rows == null || rows.isEmpty();
  }

  /**
   * 密钥列表行。
   *
   * @param secretName 密钥名（分页 cursor 载体）
   * @param secretVersion 版本号
   * @param updateTime 更新时间（毫秒时间戳）
   */
  public record Row(String secretName, int secretVersion, long updateTime) {}
}
