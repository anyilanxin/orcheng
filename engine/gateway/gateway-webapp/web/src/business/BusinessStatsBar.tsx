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
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
import { Select, Tag } from 'antd';
import { useTranslation } from 'react-i18next';
import { stateColor } from './queryApi';

export interface BusinessStatItem {
  key: string;
  label: string;
  value: number | null;
  tone?: 'blue' | 'cyan' | 'violet' | 'green' | 'orange';
  active?: boolean;
  /** 可选状态/类型细分计数（仅渲染 > 0 项） */
  breakdown?: Record<string, number>;
  /** 细分项标签格式化（默认直接显示枚举键） */
  formatBreakdownLabel?: (key: string) => string;
  /** 细分项徽章配色（默认复用 stateColor） */
  breakdownColor?: (key: string) => string;
}

export interface HeroPartitionControl {
  /** 可选业务分区清单；未提供或 fixedLabel 存在时展示只读范围标 */
  partitionIds?: number[];
  value?: number;
  onChange?: (partitionId: number) => void;
  /** 固定范围只读文案（如「分区 1」「全局部署」） */
  fixedLabel?: string;
}

interface BusinessStatsBarProps {
  items: BusinessStatItem[];
  loading?: boolean;
  partition?: HeroPartitionControl;
}

/**
 * 业务监管页顶部 Hero 卡片内嵌工具条：左侧统一承载分区切换器（或固定范围徽标），
 * 右侧无缝衔接 O(1) 统计指标与状态细分微胶囊，不额外占用下方表格垂直空间。
 */
export default function BusinessStatsBar({ items, loading, partition }: BusinessStatsBarProps) {
  const { t } = useTranslation();

  return (
    <div className="biz-hero-bar" aria-busy={loading}>
      {partition && (
        <div className="biz-hero-bar__scope">
          {partition.fixedLabel ? (
            <span className="biz-hero-scope-pill">{partition.fixedLabel}</span>
          ) : (
            <Select
              className="biz-hero-partition-select"
              value={partition.value}
              onChange={partition.onChange}
              options={(partition.partitionIds ?? []).map((id) => ({
                value: id,
                label: t('biz.common.partition', { id }),
              }))}
              placeholder={t('biz.common.partitionPlaceholder')}
            />
          )}
        </div>
      )}
      <div className="biz-hero-stats">
        {items.map((item) => {
          const tone = item.tone ?? 'blue';
          const breakdownEntries = item.breakdown
            ? Object.entries(item.breakdown).filter(([, count]) => count > 0)
            : [];
          return (
            <div
              key={item.key}
              className={`biz-hero-stat biz-hero-stat--${tone}${item.active ? ' biz-hero-stat--active' : ''}`}
            >
              <div className="biz-hero-stat__head">
                <span className="biz-hero-stat__dot" aria-hidden="true" />
                <span className="biz-hero-stat__label">{item.label}</span>
              </div>
              <div className="biz-hero-stat__body">
                <span className="biz-hero-stat__value">
                  {item.value === null ? '—' : item.value.toLocaleString()}
                </span>
                {breakdownEntries.length > 0 && (
                  <span className="biz-hero-stat__chips">
                    {breakdownEntries.map(([code, count]) => (
                      <Tag
                        key={code}
                        color={(item.breakdownColor ?? stateColor)(code)}
                        className="biz-hero-stat__chip"
                      >
                        {item.formatBreakdownLabel ? item.formatBreakdownLabel(code) : code}{' '}
                        <b>{count.toLocaleString()}</b>
                      </Tag>
                    ))}
                  </span>
                )}
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
