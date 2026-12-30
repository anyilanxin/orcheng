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
package com.anyilanxin.orcheng.sink.rdbms.write;

import com.anyilanxin.orcheng.sink.rdbms.mapper.Tables;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * flush 窗口内的待写变更集合，只在 sink 线程上访问，无需任何并发控制。
 *
 * <p>合并规则以「形态 + 表 + 主键」为键：同一实体的连续 update 在窗口内只剩最后一笔；insert 与 update
 * 各自独立并保持入队顺序，同一事务内先插后更，数据库自然收敛到最终状态。一次 flush 的语句数与窗口内 去重后的变更数线性相关，而不是与事件数相关。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ChangeBuffer {

  private final Map<String, RowChange> pending = new LinkedHashMap<>();

  /** 同窗内待插入候选人行按 task_id 建立的 O(1) 倒排索引，避免候选删除时线性扫描整个 pending 表。 */
  private final Map<Object, Set<String>> pendingCandidateInsertKeysByTaskId = new HashMap<>();

  private long lastPosition = -1L;

  /** 记录最近一次写入的变更：支持同键 UPDATE 按字段合并、INSERT+UPDATE 终态折叠、重复 INSERT 合并、候选删除清除同窗 pending INSERT。 */
  public void offer(final RowChange change) {
    if (change.kind() == RowChange.Kind.INSERT) {
      final var existing = pending.get(change.coalesceKey());
      if (existing != null
          && RowChangeMerger.mergeIntoInsert(existing.model(), change.model(), change.table())) {
        return;
      }
      pending.put(change.coalesceKey(), change);
      if (change.table() == Tables.USER_TASK_CANDIDATE && !change.keyValues().isEmpty()) {
        pendingCandidateInsertKeysByTaskId
            .computeIfAbsent(change.keyValues().getFirst(), _ -> new HashSet<>())
            .add(change.coalesceKey());
      }
      return;
    }
    if (change.kind() == RowChange.Kind.UPDATE) {
      final var existingInsert = pending.get(change.insertKey());
      if (existingInsert != null
          && RowChangeMerger.mergeIntoInsert(
              existingInsert.model(), change.model(), change.table())) {
        return;
      }
      final var existingUpdate = pending.get(change.coalesceKey());
      if (existingUpdate != null
          && RowChangeMerger.mergeIntoInsert(
              existingUpdate.model(), change.model(), change.table())) {
        return;
      }
      pending.put(change.coalesceKey(), change);
      return;
    }
    if (change.kind() == RowChange.Kind.DELETE
        && change.table() == Tables.USER_TASK_CANDIDATE
        && "task_id".equals(change.filterColumn())
        && !change.keyValues().isEmpty()) {
      final Object taskId = change.keyValues().getFirst();
      final Set<String> candidateKeys = pendingCandidateInsertKeysByTaskId.remove(taskId);
      if (candidateKeys != null) {
        for (final String key : candidateKeys) {
          pending.remove(key);
        }
      }
    }
    pending.put(change.coalesceKey(), change);
  }

  /** 记录最近处理到的日志位置；无论记录是否产出变更都必须推进，否则确认点会滞后。 */
  public void advancePosition(final long position) {
    lastPosition = position;
  }

  /**
   * @return 窗口内最近一次推进到的位置
   */
  public long lastPosition() {
    return lastPosition;
  }

  /**
   * @return 当前待写变更数（同形态同主键已去重）
   */
  public int size() {
    return pending.size();
  }

  /**
   * @return 是否没有任何待写变更
   */
  public boolean isEmpty() {
    return pending.isEmpty();
  }

  /**
   * 只读视图，供 flush 执行；内容仅在 {@link #clear()} 之后才会真正丢弃，因此 flush 失败时缓冲保持原样， 重试或记录重投递都能基于同一份内容继续。
   *
   * @return 待写变更（保持入队顺序）
   */
  public Collection<RowChange> view() {
    return pending.values();
  }

  /** flush 成功提交后清空缓冲。 */
  public void clear() {
    pending.clear();
    pendingCandidateInsertKeysByTaskId.clear();
  }
}
