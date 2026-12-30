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
package com.anyilanxin.orcheng.store.admin.modules.admin.applier.clustermeta.impl;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.admin.AdminClusterMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.admin.AdminClusterMetaLifeCycle;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import com.anyilanxin.orcheng.store.admin.modules.admin.AdminDomainStore;
import com.anyilanxin.orcheng.store.admin.modules.admin.applier.clustermeta.AdminClusterMetaApplier;

/**
 * 集群元数据创建事件应用器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class AdminClusterMetaCreatedApplierImpl implements AdminClusterMetaApplier {
  private final AdminDomainStore repositoryAdmin;

  public AdminClusterMetaCreatedApplierImpl(final SqliteAdminStore repository) {
    repositoryAdmin = repository.adminRepository();
  }

  @Override
  public void applyState(final long key, final AdminClusterMetaRecord recordValue) {
    repositoryAdmin.updateClusterMeta(recordValue);
  }

  @Override
  public AdminClusterMetaLifeCycle lifeCycle() {
    return AdminClusterMetaLifeCycle.CREATED;
  }
}
