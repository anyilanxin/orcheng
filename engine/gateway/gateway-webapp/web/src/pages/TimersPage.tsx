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
import { useCallback, useMemo, useState } from 'react';
import { App, Button, Input, Select, Space, Tabs, Tag, Tooltip, Typography } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { ReloadOutlined, SearchOutlined } from '@ant-design/icons';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router-dom';
import { time } from '../api';
import { useBrokers } from '../data/ClusterDataContext';
import {
  businessPartitionIds,
  queryTimers,
  stateColor,
  type TimerRow,
} from '../business/queryApi';
import { useCursorPage } from '../business/useCursorPage';
import { useBusinessStats } from '../business/useBusinessStats';
import BusinessStatsBar, { type BusinessStatItem } from '../business/BusinessStatsBar';
import BusinessTable from '../business/BusinessTable';
import { useFillHeight } from '../hooks/useFillHeight';
import { TimerScheduleVisual } from '../business/BusinessHeroVisuals';
import { ErrorAlert } from '../components/ErrorAlert';
import PageHeader from '../components/PageHeader';

const TIMER_STATES = ['CREATED', 'TRIGGERED', 'CANCELED'];
const TIMER_TYPES = ['DATE', 'DURATION', 'CYCLE'];
const TIMER_ELEMENT_TYPES = ['ACTIVITY', 'BOUNDARY_EVENT'];

function timerTypeColor(timerType: string | null): string {
  if (timerType === 'CYCLE') {
    return 'purple';
  }
  if (timerType === 'DURATION') {
    return 'cyan';
  }
  if (timerType === 'DATE') {
    return 'blue';
  }
  return 'default';
}

/** 定时任务监控：开始事件定时（START_EVENT_TIMER）与活动/边界定时（TIMER）双 Tab，均须显式业务分区 */
export default function TimersPage() {
  const { t } = useTranslation();
  const { message } = App.useApp();
  const navigate = useNavigate();
  const brokers = useBrokers();
  const partitionIds = useMemo(() => businessPartitionIds(brokers), [brokers]);
  const [partitionId, setPartitionId] = useState<number>();
  const effectivePartition = partitionId ?? partitionIds[0];

  const [startEvent, setStartEvent] = useState(true);
  const [state, setState] = useState('');
  const [timerType, setTimerType] = useState('');
  const [elementType, setElementType] = useState('');
  const [definitionKey, setDefinitionKey] = useState('');
  const [tenantId, setTenantId] = useState('');
  const [applied, setApplied] = useState({
    state: '',
    timerType: '',
    elementType: '',
    definitionKey: '',
    tenantId: '',
  });

  const filterKey = `${effectivePartition ?? ''}|${startEvent}|${applied.state}|${applied.timerType}|${startEvent ? '' : applied.elementType}|${applied.definitionKey}|${applied.tenantId}`;
  const pager = useCursorPage({
    build: (after) => ({
      partitionId: effectivePartition ?? 0,
      startEvent,
      afterId: after,
      limit: 50,
      state: applied.state || undefined,
      timerType: applied.timerType || undefined,
      elementType: startEvent ? undefined : applied.elementType || undefined,
      definitionKey: applied.definitionKey || undefined,
      tenantId: applied.tenantId || undefined,
    }),
    fetcher: queryTimers,
    filterKey,
    enabled: effectivePartition != null,
  });
  const statsState = useBusinessStats({
    domain: 'timer',
    partitionId: effectivePartition,
    enabled: effectivePartition != null,
  });

  const copyConfig = useCallback(
    (value: string | number) => ({
      text: String(value),
      tooltips: false as const,
      onCopy: () => message.success(t('biz.common.copied')),
    }),
    [message, t],
  );

  const elementTypeTag = useCallback(
    (value: string | null) => {
      if (!value) {
        return '-';
      }
      if (value === 'ACTIVITY') {
        return <Tag color="blue">{t('biz.subscription.typeActivity')}</Tag>;
      }
      if (value === 'BOUNDARY_EVENT') {
        return <Tag color="purple">{t('biz.subscription.typeBoundary')}</Tag>;
      }
      if (value === 'PROCESS_START_EVENT') {
        return <Tag color="cyan">{t('biz.subscription.typeStart')}</Tag>;
      }
      return <Tag>{value}</Tag>;
    },
    [t],
  );

  const renderDueDate = useCallback(
    (dueDate: number) => {
      if (!dueDate || dueDate <= 0) {
        return '-';
      }
      const overdue = dueDate < Date.now();
      return (
        <Space size={6} wrap={false}>
          <span>{time(dueDate)}</span>
          {overdue && <Tag color="volcano">{t('biz.timer.overdue')}</Tag>}
        </Space>
      );
    },
    [t],
  );

  const columns = useMemo<ColumnsType<TimerRow>>(() => {
    if (startEvent) {
      return [
        {
          title: t('biz.timer.id'),
          dataIndex: 'id',
          key: 'id',
          width: 190,
          fixed: 'left',
          render: (value: number) => <Typography.Text copyable={copyConfig(value)}>{value}</Typography.Text>,
        },
        {
          title: t('biz.timer.activePartition'),
          dataIndex: 'partitionId',
          key: 'partitionId',
          width: 100,
          render: (value: number) => <Tag color="blue">P{value}</Tag>,
        },
        {
          title: t('biz.timer.originShard'),
          dataIndex: 'shardId',
          key: 'shardId',
          width: 105,
          render: (value: number, row) => {
            const proxied = value !== row.partitionId;
            const tag = <Tag color={proxied ? 'purple' : 'default'}>S{value}</Tag>;
            return proxied ? (
              <Tooltip title={t('biz.timer.proxiedShardHint', { shardId: value, partitionId: row.partitionId })}>
                {tag}
              </Tooltip>
            ) : (
              tag
            );
          },
        },
        {
          title: t('biz.definition.key'),
          dataIndex: 'processDefinitionKey',
          key: 'processDefinitionKey',
          width: 190,
          render: (value: string | null) =>
            value ? (
              <Typography.Text copyable={copyConfig(value)} ellipsis={{ tooltip: value }}>
                {value}
              </Typography.Text>
            ) : (
              '-'
            ),
        },
        {
          title: t('biz.subscription.activityKey'),
          dataIndex: 'activityDefinitionKey',
          key: 'activityDefinitionKey',
          width: 170,
          render: (value: string | null) =>
            value ? <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text> : '-',
        },
        {
          title: t('biz.timer.timerType'),
          dataIndex: 'timerType',
          key: 'timerType',
          width: 110,
          render: (value: string | null) => (value ? <Tag color={timerTypeColor(value)}>{value}</Tag> : '-'),
        },
        {
          title: t('biz.timer.content'),
          dataIndex: 'timerContent',
          key: 'timerContent',
          width: 190,
          render: (value: string | null) => (
            <Typography.Text code ellipsis={{ tooltip: value || undefined }}>
              {value || '-'}
            </Typography.Text>
          ),
        },
        {
          title: t('biz.timer.dueDate'),
          dataIndex: 'dueDate',
          key: 'dueDate',
          width: 230,
          render: renderDueDate,
        },
        {
          title: t('biz.timer.repetitions'),
          dataIndex: 'repetitions',
          key: 'repetitions',
          width: 90,
          render: (value: number) => (value < 0 ? '∞' : value),
        },
        {
          title: t('biz.common.state'),
          dataIndex: 'state',
          key: 'state',
          width: 110,
          render: (value: string) => <Tag color={stateColor(value)}>{value}</Tag>,
        },
        {
          title: t('biz.common.startTime'),
          key: 'startTime',
          width: 170,
          render: (_, row) => time(row.startTime),
        },
        {
          title: t('biz.common.tenant'),
          dataIndex: 'tenantId',
          key: 'tenantId',
          width: 110,
          render: (value: string | null) => value || '-',
        },
      ];
    }

    return [
      {
        title: t('biz.timer.id'),
        dataIndex: 'id',
        key: 'id',
        width: 190,
        fixed: 'left',
        render: (value: number) => <Typography.Text copyable={copyConfig(value)}>{value}</Typography.Text>,
      },
      {
        title: t('biz.timer.elementType'),
        dataIndex: 'timerElementType',
        key: 'timerElementType',
        width: 130,
        render: elementTypeTag,
      },
      {
        title: t('biz.subscription.interrupting'),
        dataIndex: 'interrupting',
        key: 'interrupting',
        width: 100,
        render: (value: boolean) => (
          <Tag color={value ? 'orange' : 'default'}>
            {value ? t('biz.subscription.interruptingYes') : t('biz.subscription.interruptingNo')}
          </Tag>
        ),
      },
      {
        title: t('biz.timer.timerType'),
        dataIndex: 'timerType',
        key: 'timerType',
        width: 110,
        render: (value: string | null) => (value ? <Tag color={timerTypeColor(value)}>{value}</Tag> : '-'),
      },
      {
        title: t('biz.timer.content'),
        dataIndex: 'timerContent',
        key: 'timerContent',
        width: 190,
        render: (value: string | null) => (
          <Typography.Text code ellipsis={{ tooltip: value || undefined }}>
            {value || '-'}
          </Typography.Text>
        ),
      },
      {
        title: t('biz.timer.dueDate'),
        dataIndex: 'dueDate',
        key: 'dueDate',
        width: 230,
        render: renderDueDate,
      },
      {
        title: t('biz.timer.repetitions'),
        dataIndex: 'repetitions',
        key: 'repetitions',
        width: 90,
        render: (value: number) => (value < 0 ? '∞' : value),
      },
      {
        title: t('biz.common.state'),
        dataIndex: 'state',
        key: 'state',
        width: 110,
        render: (value: string) => <Tag color={stateColor(value)}>{value}</Tag>,
      },
      {
        title: t('biz.instance.id'),
        dataIndex: 'processInstanceId',
        key: 'processInstanceId',
        width: 180,
        render: (value: number) =>
          value > 0 && effectivePartition != null ? (
            <Typography.Link onClick={() => navigate(`/instances/${effectivePartition}/${value}?from=timers`)}>
              {value}
            </Typography.Link>
          ) : (
            value > 0 ? value : '-'
          ),
      },
      {
        title: t('biz.subscription.activityInstanceId'),
        dataIndex: 'activityInstanceId',
        key: 'activityInstanceId',
        width: 180,
        render: (value: number) =>
          value > 0 ? <Typography.Text copyable={copyConfig(value)}>{value}</Typography.Text> : '-',
      },
      {
        title: t('biz.definition.key'),
        dataIndex: 'processDefinitionKey',
        key: 'processDefinitionKey',
        width: 180,
        render: (value: string | null) =>
          value ? <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text> : '-',
      },
      {
        title: t('biz.subscription.activityKey'),
        dataIndex: 'activityDefinitionKey',
        key: 'activityDefinitionKey',
        width: 170,
        render: (value: string | null) =>
          value ? <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text> : '-',
      },
      {
        title: t('biz.common.startTime'),
        key: 'startTime',
        width: 170,
        render: (_, row) => time(row.startTime),
      },
      {
        title: t('biz.common.tenant'),
        dataIndex: 'tenantId',
        key: 'tenantId',
        width: 110,
        render: (value: string | null) => value || '-',
      },
    ];
  }, [copyConfig, effectivePartition, elementTypeTag, navigate, renderDueDate, startEvent, t]);

  const statItems = useMemo<BusinessStatItem[]>(
    () => [
      {
        key: 'total',
        label: t('biz.stats.timerTotal'),
        value: statsState.stats ? statsState.stats.total : null,
        tone: 'orange',
      },
      {
        key: 'startEvent',
        label: t('biz.stats.timerStart'),
        value: statsState.stats ? (statsState.stats.groups.startEvent ?? 0) : null,
        tone: 'cyan',
        active: startEvent,
        breakdown: statsState.stats?.states.startEvent,
      },
      {
        key: 'activity',
        label: t('biz.stats.timerActivity'),
        value: statsState.stats ? (statsState.stats.groups.activity ?? 0) : null,
        tone: 'blue',
        active: !startEvent,
        breakdown: statsState.stats?.states.activity,
      },
    ],
    [startEvent, statsState.stats, t],
  );

  const applyFilters = () =>
    setApplied({ state, timerType, elementType, definitionKey, tenantId });
  const { pageRef, fillHeight } = useFillHeight();

  return (
    <div className="page page--fill" ref={pageRef} style={fillHeight ? { height: fillHeight } : undefined}>
      <PageHeader
        eyebrow={t('biz.header.eyebrow')}
        title={t('biz.timer.title')}
        description={t('biz.timer.description')}
        visual={<TimerScheduleVisual />}
        compact
        toolbar={
          <BusinessStatsBar
            items={statItems}
            loading={statsState.loading}
            partition={{ partitionIds, value: effectivePartition, onChange: setPartitionId }}
          />
        }
      />
      {pager.error && <ErrorAlert message={pager.error} />}
      <BusinessTable
        rowKey="id"
        columns={columns}
        dataSource={pager.rows}
        loading={pager.loading}
        pager={pager}
        emptyText={t('biz.common.empty')}
        summary={t('biz.timer.summary')}
        summaryNote={
          effectivePartition != null
            ? `${startEvent ? t('biz.timer.tabStart') : t('biz.timer.tabActivity')} · ${t('biz.common.partition', { id: effectivePartition })}`
            : undefined
        }
        top={
          <>
            <Tabs
              className="biz-scope-tabs"
              activeKey={startEvent ? 'start' : 'activity'}
              onChange={(key) => {
                setStartEvent(key === 'start');
                setElementType('');
                setApplied((prev) => ({ ...prev, elementType: '' }));
              }}
              items={[
                { key: 'start', label: t('biz.timer.tabStart') },
                { key: 'activity', label: t('biz.timer.tabActivity') },
              ]}
            />
            <div className="biz-filters">
              <Select
                allowClear
                placeholder={t('biz.common.filterState')}
                value={state || undefined}
                onChange={(value) => setState(value ?? '')}
                options={TIMER_STATES.map((value) => ({ value, label: value }))}
                className="biz-toolbar__select"
              />
              {!startEvent && (
                <Select
                  allowClear
                  placeholder={t('biz.timer.filterElementType')}
                  value={elementType || undefined}
                  onChange={(value) => setElementType(value ?? '')}
                  options={TIMER_ELEMENT_TYPES.map((value) => ({ value, label: value }))}
                  className="biz-toolbar__select"
                />
              )}
              <Select
                allowClear
                placeholder={t('biz.timer.filterTimerType')}
                value={timerType || undefined}
                onChange={(value) => setTimerType(value ?? '')}
                options={TIMER_TYPES.map((value) => ({ value, label: value }))}
                className="biz-toolbar__select"
              />
              <Input
                allowClear
                placeholder={t('biz.common.filterDefinitionKey')}
                value={definitionKey}
                onChange={(e) => setDefinitionKey(e.target.value)}
                onPressEnter={applyFilters}
                className="biz-toolbar__input"
              />
              <Input
                allowClear
                placeholder={t('biz.common.filterTenant')}
                value={tenantId}
                onChange={(e) => setTenantId(e.target.value)}
                onPressEnter={applyFilters}
                className="biz-toolbar__input"
              />
              <Button type="primary" icon={<SearchOutlined />} onClick={applyFilters}>
                {t('biz.common.search')}
              </Button>
              <Button
                icon={<ReloadOutlined />}
                onClick={() => {
                  pager.refresh();
                  statsState.refresh();
                }}
              >
                {t('biz.common.refresh')}
              </Button>
            </div>
          </>
        }
      />
    </div>
  );
}
