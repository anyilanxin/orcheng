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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.actor.scheduling.cache;

import com.anyilanxin.orcheng.actor.scheduling.PendingCommandRegistry;
import java.util.HashMap;
import java.util.Map;
import org.agrona.collections.LongHashSet;

/**
 * 按 {@code lifeCycle} 分键、容量有界的线程安全 {@link PendingCommandRegistry}。
 *
 * <p>只跟踪底层映射中存在的 intent，其余 lifeCycle 一律静默忽略。每个被跟踪的 lifeCycle 拥有独立的 {@link BoundedKeySet}，总上界即各
 * intent 上界之和；单 intent 场景走字段快路径，避免每批暂存分配 {@link HashMap}。
 *
 * @param <L> 命令生命周期类型（在途去重的命名空间）
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BoundedPendingCommandRegistry<L> implements PendingCommandRegistry.Stageable<L> {

  private final Map<L, BoundedKeySet> sets;
  // 单 intent 快路径缓存（最常见场景仅跟踪单一 TRIGGER intent，跳过 Map 哈希查找与暂存 HashMap 分配）
  private final L singleKey;
  private final BoundedKeySet singleSet;

  /**
   * 基于预构建的 lifeCycle 到集合映射创建注册表。
   *
   * @param sets 被跟踪 lifeCycle 到其有界底层集合的映射；将以不可变方式持有
   */
  public BoundedPendingCommandRegistry(final Map<L, BoundedKeySet> sets) {
    this.sets = Map.copyOf(sets);
    if (this.sets.size() == 1) {
      final var entry = this.sets.entrySet().iterator().next();
      this.singleKey = entry.getKey();
      this.singleSet = entry.getValue();
    } else {
      this.singleKey = null;
      this.singleSet = null;
    }
  }

  /** 创建恰好跟踪给定 lifeCycle 的注册表，每个 lifeCycle 由默认容量的集合承载，其大小经 {@code metrics} 上报。 */
  @SafeVarargs
  public static <L> BoundedPendingCommandRegistry<L> forIntents(
      final RegistryMetrics<L> metrics, final L... lifeCycles) {
    final Map<L, BoundedKeySet> built = new HashMap<>();
    for (final L lifeCycle : lifeCycles) {
      built.put(lifeCycle, new BoundedKeySet(metrics.forLifeCycle(lifeCycle)));
    }
    return new BoundedPendingCommandRegistry<>(built);
  }

  private BoundedKeySet findSet(final L lifeCycle) {
    if (singleKey != null) {
      return matchesSingleKey(lifeCycle) ? singleSet : null;
    }
    return sets.get(lifeCycle);
  }

  private boolean matchesSingleKey(final L lifeCycle) {
    return singleKey == lifeCycle || singleKey.equals(lifeCycle);
  }

  @Override
  public void add(final L lifeCycle, final long key) {
    final var set = findSet(lifeCycle);
    if (set != null) {
      set.add(key);
    }
  }

  @Override
  public boolean contains(final L lifeCycle, final long key) {
    final var set = findSet(lifeCycle);
    return set != null && set.contains(key);
  }

  @Override
  public void remove(final L lifeCycle, final long key) {
    final var set = findSet(lifeCycle);
    if (set != null) {
      set.remove(key);
    }
  }

  @Override
  public int size(final L lifeCycle) {
    final var set = findSet(lifeCycle);
    return set == null ? 0 : set.size();
  }

  @Override
  public void clear() {
    if (singleSet != null) {
      singleSet.clear();
    } else {
      sets.values().forEach(BoundedKeySet::clear);
    }
  }

  @Override
  public Staging<L> stage() {
    return singleKey != null ? new SingleIntentStagedRegistry() : new MultiIntentStagedRegistry();
  }

  /** 单 intent 专用暂存会话：单 key 内联零集合分配，≥ 2 key 时延迟升为初始容量 16 的 {@link LongHashSet}。 */
  private final class SingleIntentStagedRegistry implements Staging<L> {

    private boolean hasFirstKey;
    private long firstKey;
    private LongHashSet buffered;
    private boolean committed;

    @Override
    public void add(final L lifeCycle, final long key) {
      if (!matchesSingleKey(lifeCycle)) {
        return;
      }
      if (buffered != null) {
        buffered.add(key);
        return;
      }
      if (!hasFirstKey) {
        hasFirstKey = true;
        firstKey = key;
        return;
      }
      if (firstKey == key) {
        return;
      }
      buffered = new LongHashSet(16);
      buffered.add(firstKey);
      buffered.add(key);
    }

    @Override
    public boolean contains(final L lifeCycle, final long key) {
      if (!matchesSingleKey(lifeCycle)) {
        return false;
      }
      if (hasFirstKey) {
        if (buffered != null) {
          if (buffered.contains(key)) {
            return true;
          }
        } else if (firstKey == key) {
          return true;
        }
      }
      return singleSet.contains(key);
    }

    @Override
    public void remove(final L lifeCycle, final long key) {
      throw new UnsupportedOperationException(
          "StagedRegistry only buffers additions and cannot remove keys from the backing registry");
    }

    @Override
    public int size(final L lifeCycle) {
      if (!matchesSingleKey(lifeCycle)) {
        return 0;
      }
      final int localSize = buffered != null ? buffered.size() : (hasFirstKey ? 1 : 0);
      return singleSet.size() + localSize;
    }

    @Override
    public void clear() {
      throw new UnsupportedOperationException(
          "StagedRegistry only buffers additions and cannot clear the backing registry");
    }

    @Override
    public void commit() {
      committed = true;
      if (buffered != null) {
        if (!buffered.isEmpty()) {
          singleSet.addAll(buffered);
        }
      } else if (hasFirstKey) {
        singleSet.add(firstKey);
      }
    }

    @Override
    public void rollback() {
      if (!committed) {
        hasFirstKey = false;
        if (buffered != null) {
          buffered.clear();
        }
        return;
      }
      committed = false;
      if (buffered != null) {
        if (!buffered.isEmpty()) {
          singleSet.removeAll(buffered);
        }
      } else if (hasFirstKey) {
        singleSet.remove(firstKey);
      }
    }
  }

  /**
   * 多 intent 暂存会话。
   *
   * <p>在 {@link #commit()} 或 {@link #rollback()} 被调用前，变更只触碰本地缓冲；读取先查缓冲、再回落到底层的 per-lifeCycle 集合。
   */
  private final class MultiIntentStagedRegistry implements Staging<L> {

    private Map<L, LongHashSet> buffered;
    private boolean committed;

    @Override
    public void add(final L lifeCycle, final long key) {
      if (!sets.containsKey(lifeCycle)) {
        return;
      }
      buffer(lifeCycle).add(key);
    }

    @Override
    public boolean contains(final L lifeCycle, final long key) {
      final var set = sets.get(lifeCycle);
      if (set == null) {
        return false;
      }
      if (buffered != null) {
        final var bufferedSet = buffered.get(lifeCycle);
        if (bufferedSet != null && bufferedSet.contains(key)) {
          return true;
        }
      }
      return set.contains(key);
    }

    @Override
    public void remove(final L lifeCycle, final long key) {
      throw new UnsupportedOperationException(
          "StagedRegistry only buffers additions and cannot remove keys from the backing registry");
    }

    @Override
    public int size(final L lifeCycle) {
      final var set = sets.get(lifeCycle);
      if (set == null) {
        return 0;
      }
      final int bufferedCount =
          buffered == null
              ? 0
              : (buffered.get(lifeCycle) == null ? 0 : buffered.get(lifeCycle).size());
      return set.size() + bufferedCount;
    }

    @Override
    public void clear() {
      throw new UnsupportedOperationException(
          "StagedRegistry only buffers additions and cannot clear the backing registry");
    }

    @Override
    public void commit() {
      committed = true;
      if (buffered == null) {
        return;
      }
      for (final var entry : buffered.entrySet()) {
        final var set = sets.get(entry.getKey());
        if (set != null) {
          set.addAll(entry.getValue());
        }
      }
    }

    @Override
    public void rollback() {
      if (!committed) {
        if (buffered != null) {
          buffered.values().forEach(LongHashSet::clear);
        }
        return;
      }
      committed = false;
      if (buffered == null) {
        return;
      }
      for (final var entry : buffered.entrySet()) {
        final var set = sets.get(entry.getKey());
        if (set != null) {
          set.removeAll(entry.getValue());
        }
      }
    }

    private LongHashSet buffer(final L lifeCycle) {
      if (buffered == null) {
        buffered = new HashMap<>();
      }
      return buffered.computeIfAbsent(lifeCycle, ignored -> new LongHashSet());
    }
  }
}
