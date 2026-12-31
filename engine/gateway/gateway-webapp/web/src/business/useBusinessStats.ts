/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
import { useCallback, useEffect, useRef, useState } from 'react';
import {
  queryBusinessStats,
  type BusinessStatsDomain,
  type BusinessStatsVo,
} from './queryApi';

interface UseBusinessStatsOptions {
  domain: BusinessStatsDomain;
  partitionId?: number;
  enabled?: boolean;
}

export interface BusinessStatsState {
  stats: BusinessStatsVo | null;
  loading: boolean;
  refresh: () => void;
}

/** 拉取分区级 O(1) 业务统计指标；分区切换或手动刷新时重新获取，忽略过期竞态回包 */
export function useBusinessStats({
  domain,
  partitionId,
  enabled = true,
}: UseBusinessStatsOptions): BusinessStatsState {
  const [stats, setStats] = useState<BusinessStatsVo | null>(null);
  const [loading, setLoading] = useState(enabled);
  const [tick, setTick] = useState(0);
  const reqSeq = useRef(0);

  const refresh = useCallback(() => {
    setTick((n) => n + 1);
  }, []);

  useEffect(() => {
    if (!enabled) {
      setStats(null);
      setLoading(false);
      return;
    }
    const seq = ++reqSeq.current;
    setLoading(true);
    queryBusinessStats(domain, partitionId)
      .then((res) => {
        if (seq === reqSeq.current) {
          setStats(res);
        }
      })
      .catch(() => {
        if (seq === reqSeq.current) {
          setStats(null);
        }
      })
      .finally(() => {
        if (seq === reqSeq.current) {
          setLoading(false);
        }
      });
  }, [domain, partitionId, enabled, tick]);

  return { stats, loading, refresh };
}
