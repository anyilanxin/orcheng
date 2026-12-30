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
package com.anyilanxin.orcheng.store.admin.modules.partition.entity;

import lombok.Data;

/**
 * partition_member_meta 表行实体（属性=数据库列，纯简单类型）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
@Data
public class PartitionMemberMetaEntity {
  private String ownerKind;
  private long ownerId;
  private String scope;
  private String partitionGroup = "";
  private int partitionId = -1;
  private int position;
  private String memberId = "";
  private int priority = -1;
}
