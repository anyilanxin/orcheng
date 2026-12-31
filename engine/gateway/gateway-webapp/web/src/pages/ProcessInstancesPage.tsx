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
import { App, Button, Input, Popconfirm, Select, Tabs, Tag } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { DeleteOutlined, ReloadOutlined, SearchOutlined } from '@ant-design/icons';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router-dom';
import { time } from '../api';
import { useBrokers } from '../data/ClusterDataContext';
import BusinessStatsBar, { type BusinessStatItem } from '../business/BusinessStatsBar';
import { InstanceTraceVisual } from '../business/BusinessHeroVisuals';
import { useBusinessStats } from '../business/useBusinessStats';
import {
  businessPartitionIds,
  deleteInstanceHistory,
  queryInstances,
  stateColor,
  type InstanceRow,
} from '../business/queryApi';
import { useCursorPage } from '../business/useCursorPage';
import BusinessTable from '../business/BusinessTable';
import { useFillHeight } from '../hooks/useFillHeight';
import { ErrorAlert } from '../components/ErrorAlert';
import PageHeader from '../components/PageHeader';

/** 流程实例监控：分区选择 + 运行中/已完结双入口（tab）+ 值级过滤 + cursor 分页 + 点击进入独立实例详情页 */
export default function ProcessInstancesPage() {
  const { t } = useTranslation();
  const { message } = App.useApp();
  const navigate = useNavigate();
  const brokers = useBrokers();
  const partitionIds = useMemo(() => businessPartitionIds(brokers), [brokers]);
  const [partitionId, setPartitionId] = useState<number>();
  const effectivePartition = partitionId ?? partitionIds[0];
  const [completed, setCompleted] = useState(false);
  const [state, setState] = useState('');
  const [definitionKey, setDefinitionKey] = useState('');
  const [tenantId, setTenantId] = useState('');
  const [applied, setApplied] = useState({ state: '', definitionKey: '', tenantId: '' });
  const [deletingId, setDeletingId] = useState<string | null>(null);

  const filterKey = `${effectivePartition ?? ''}|${completed}|${applied.state}|${applied.definitionKey}|${applied.tenantId}`;
  const pager = useCursorPage({
    build: (after) => ({
      partitionId: effectivePartition ?? 0,
      completed,
      afterInstanceId: after,
      limit: 50,
      state: applied.state || undefined,
      definitionKey: applied.definitionKey || undefined,
      tenantId: applied.tenantId || undefined,
    }),
    fetcher: queryInstances,
    filterKey,
    enabled: effectivePartition != null,
  });
  const statsState = useBusinessStats({
    domain: 'instance',
    partitionId: effectivePartition,
    enabled: effectivePartition != null,
  });

  const stateOptions = useMemo(() => {
    const running = ['ACTIVATED', 'SUSPENDED', 'TERMINATING', 'CANCEL'];
    const finished = ['COMPLETED', 'TERMINATED', 'CANCELED'];
    return (completed ? finished : running).map((value) => ({ value, label: value }));
  }, [completed]);

  const handleDeleteHistory = useCallback(
    async (instanceId: string) => {
      setDeletingId(instanceId);
      try {
        await deleteInstanceHistory(instanceId);
        message.success(t('biz.instance.deleteHistorySuccess', { id: instanceId }));
        pager.refresh();
        statsState.refresh();
      } catch (err) {
        message.error(err instanceof Error ? err.message : String(err));
      } finally {
        setDeletingId(null);
      }
    },
    [message, pager, statsState, t],
  );

  const columns = useMemo<ColumnsType<InstanceRow>>(() => {
    const base: ColumnsType<InstanceRow> = [
      { title: t('biz.instance.id'), dataIndex: 'id', key: 'id', width: 110 },
      {
        title: t('biz.instance.definition'),
        key: 'definition',
        width: 230,
        ellipsis: true,
        render: (_, row) => row.definitionName ?? row.definitionKey ?? '-',
      },
      {
        title: t('biz.common.state'),
        dataIndex: 'state',
        key: 'state',
        width: 110,
        render: (value: string) => <Tag color={stateColor(value)}>{value}</Tag>,
      },
      { title: t('biz.common.startTime'), key: 'startTime', width: 170, render: (_, row) => time(row.startTime) },
      { title: t('biz.common.endTime'), key: 'endTime', width: 170, render: (_, row) => time(row.endTime) },
      {
        title: t('biz.instance.businessKey'),
        dataIndex: 'businessKey',
        key: 'businessKey',
        width: 130,
        render: (value: string | null) => value ?? '-',
      },
      {
        title: t('biz.instance.startUser'),
        dataIndex: 'startUser',
        key: 'startUser',
        width: 110,
        render: (value: string | null) => value ?? '-',
      },
      {
        title: t('biz.common.tenant'),
        dataIndex: 'tenantId',
        key: 'tenantId',
        width: 110,
        render: (value: string | null) => value ?? '-',
      },
    ];
    if (completed) {
      base.push({
        title: t('biz.instance.action'),
        key: 'action',
        width: 96,
        fixed: 'right',
        render: (_, row) => (
          <span onClick={(e) => e.stopPropagation()}>
            <Popconfirm
              title={t('biz.instance.deleteHistoryConfirmTitle')}
              description={t('biz.instance.deleteHistoryConfirmDesc', { id: row.id })}
              okButtonProps={{ danger: true }}
              onConfirm={() => handleDeleteHistory(row.id)}
            >
              <Button
                type="link"
                danger
                size="small"
                icon={<DeleteOutlined />}
                loading={deletingId === row.id}
              >
                {t('biz.instance.deleteHistoryShort')}
              </Button>
            </Popconfirm>
          </span>
        ),
      });
    }
    return base;
  }, [completed, deletingId, handleDeleteHistory, t]);

  const statItems = useMemo<BusinessStatItem[]>(
    () => [
      {
        key: 'total',
        label: t('biz.stats.instanceTotal'),
        value: statsState.stats ? statsState.stats.total : null,
        tone: 'blue',
      },
      {
        key: 'running',
        label: t('biz.stats.instanceRunning'),
        value: statsState.stats ? (statsState.stats.groups.running ?? 0) : null,
        tone: 'cyan',
        active: !completed,
        breakdown: statsState.stats?.states.running,
      },
      {
        key: 'completed',
        label: t('biz.stats.instanceCompleted'),
        value: statsState.stats ? (statsState.stats.groups.completed ?? 0) : null,
        tone: 'green',
        active: completed,
        breakdown: statsState.stats?.states.completed,
      },
    ],
    [completed, statsState.stats, t],
  );

  const applyFilters = () => setApplied({ state, definitionKey, tenantId });

  const { pageRef, fillHeight } = useFillHeight();

  return (
    <div className="page page--fill" ref={pageRef} style={fillHeight ? { height: fillHeight } : undefined}>
      <PageHeader
        eyebrow={t('biz.header.eyebrow')}
        title={t('biz.instance.title')}
        description={t('biz.instance.description')}
        visual={<InstanceTraceVisual />}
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
        summary={t('biz.instance.summary')}
        summaryNote={completed ? t('biz.instance.tabCompleted') : t('biz.instance.tabRunning')}
        onRowClick={(row) => {
          if (effectivePartition != null) {
            navigate(`/instances/${effectivePartition}/${row.id}`);
          }
        }}
        top={
          <>
            <Tabs
              className="biz-scope-tabs"
              activeKey={completed ? 'completed' : 'running'}
              onChange={(key) => {
                setCompleted(key === 'completed');
                setState('');
                setApplied((prev) => ({ ...prev, state: '' }));
              }}
              items={[
                { key: 'running', label: t('biz.instance.tabRunning') },
                { key: 'completed', label: t('biz.instance.tabCompleted') },
              ]}
            />
            <div className="biz-filters">
              <Select
                allowClear
                placeholder={t('biz.common.filterState')}
                value={state || undefined}
                onChange={(value) => setState(value ?? '')}
                options={stateOptions}
                className="biz-toolbar__select"
              />
              <Input
                allowClear
                prefix={<SearchOutlined />}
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
