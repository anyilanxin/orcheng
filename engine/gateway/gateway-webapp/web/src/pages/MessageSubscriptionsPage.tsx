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
import { App, Button, Input, Tabs, Tag, Typography } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { ReloadOutlined, SearchOutlined } from '@ant-design/icons';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router-dom';
import { useBrokers } from '../data/ClusterDataContext';
import {
  businessPartitionIds,
  queryMessageSubscriptions,
  type MessageSubscriptionRow,
} from '../business/queryApi';
import { useCursorPage } from '../business/useCursorPage';
import { useBusinessStats } from '../business/useBusinessStats';
import BusinessStatsBar, { type BusinessStatItem } from '../business/BusinessStatsBar';
import BusinessTable from '../business/BusinessTable';
import { useFillHeight } from '../hooks/useFillHeight';
import { MessageSubscriptionVisual } from '../business/BusinessHeroVisuals';
import { ErrorAlert } from '../components/ErrorAlert';
import PageHeader from '../components/PageHeader';

/** 消息订阅监控：开始事件（全局 · 部署分区 1）与活动订阅（显式业务分区）双 Tab + 值级过滤 + cursor 分页 */
export default function MessageSubscriptionsPage() {
  const { t } = useTranslation();
  const { message } = App.useApp();
  const navigate = useNavigate();
  const brokers = useBrokers();
  const partitionIds = useMemo(() => businessPartitionIds(brokers), [brokers]);
  const [partitionId, setPartitionId] = useState<number>();
  const effectivePartition = partitionId ?? partitionIds[0];

  const [startEvent, setStartEvent] = useState(true);
  const [messageName, setMessageName] = useState('');
  const [correlationKey, setCorrelationKey] = useState('');
  const [definitionKey, setDefinitionKey] = useState('');
  const [tenantId, setTenantId] = useState('');
  const [applied, setApplied] = useState({
    messageName: '',
    correlationKey: '',
    definitionKey: '',
    tenantId: '',
  });

  // start Tab 走全局部署分区 1，与 effectivePartition 解耦避免 brokers 就绪时重复查询
  const scopeKey = startEvent ? 'start' : `activity|${effectivePartition ?? ''}`;
  const filterKey = `${scopeKey}|${applied.messageName}|${startEvent ? '' : applied.correlationKey}|${applied.definitionKey}|${applied.tenantId}`;
  const pager = useCursorPage({
    build: (after) => ({
      partitionId: startEvent ? undefined : effectivePartition,
      startEvent,
      afterId: after,
      limit: 50,
      messageName: applied.messageName || undefined,
      correlationKey: startEvent ? undefined : applied.correlationKey || undefined,
      definitionKey: applied.definitionKey || undefined,
      tenantId: applied.tenantId || undefined,
    }),
    fetcher: queryMessageSubscriptions,
    filterKey,
    enabled: startEvent || effectivePartition != null,
  });
  const statsState = useBusinessStats({
    domain: 'message-subscription',
    partitionId: startEvent ? undefined : effectivePartition,
    enabled: startEvent || effectivePartition != null,
  });

  const copyConfig = useCallback(
    (value: string | number) => ({
      text: String(value),
      tooltips: false as const,
      onCopy: () => message.success(t('biz.common.copied')),
    }),
    [message, t],
  );

  const subscriptionTypeTag = useCallback(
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

  const columns = useMemo<ColumnsType<MessageSubscriptionRow>>(() => {
    if (startEvent) {
      return [
        {
          title: t('biz.message.id'),
          dataIndex: 'id',
          key: 'id',
          width: 190,
          fixed: 'left',
          render: (value: number) => <Typography.Text copyable={copyConfig(value)}>{value}</Typography.Text>,
        },
        {
          title: t('biz.message.name'),
          dataIndex: 'messageName',
          key: 'messageName',
          width: 200,
          fixed: 'left',
          ellipsis: true,
          render: (value: string | null) =>
            value ? <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text> : '-',
        },
        {
          title: t('biz.definition.key'),
          dataIndex: 'processDefinitionKey',
          key: 'processDefinitionKey',
          width: 200,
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
          title: t('biz.subscription.definitionId'),
          dataIndex: 'processDefinitionId',
          key: 'processDefinitionId',
          width: 190,
          render: (value: number) =>
            value > 0 ? <Typography.Text copyable={copyConfig(value)}>{value}</Typography.Text> : '-',
        },
        {
          title: t('biz.subscription.activityKey'),
          dataIndex: 'activityDefinitionKey',
          key: 'activityDefinitionKey',
          width: 180,
          render: (value: string | null) =>
            value ? <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text> : '-',
        },
        {
          title: t('biz.common.tenant'),
          dataIndex: 'tenantId',
          key: 'tenantId',
          width: 120,
          render: (value: string | null) => value || '-',
        },
      ];
    }

    return [
      {
        title: t('biz.message.id'),
        dataIndex: 'id',
        key: 'id',
        width: 190,
        fixed: 'left',
        render: (value: number) => <Typography.Text copyable={copyConfig(value)}>{value}</Typography.Text>,
      },
      {
        title: t('biz.message.name'),
        dataIndex: 'messageName',
        key: 'messageName',
        width: 180,
        fixed: 'left',
        ellipsis: true,
        render: (value: string | null) =>
          value ? <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text> : '-',
      },
      {
        title: t('biz.message.correlationKey'),
        dataIndex: 'correlationKey',
        key: 'correlationKey',
        width: 180,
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
        title: t('biz.subscription.type'),
        dataIndex: 'messageType',
        key: 'messageType',
        width: 130,
        render: subscriptionTypeTag,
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
        title: t('biz.instance.id'),
        dataIndex: 'processInstanceId',
        key: 'processInstanceId',
        width: 180,
        render: (value: number) =>
          value > 0 && effectivePartition != null ? (
            <Typography.Link
              onClick={() => navigate(`/instances/${effectivePartition}/${value}?from=message-subscriptions`)}
            >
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
        title: t('biz.common.tenant'),
        dataIndex: 'tenantId',
        key: 'tenantId',
        width: 110,
        render: (value: string | null) => value || '-',
      },
    ];
  }, [copyConfig, effectivePartition, navigate, startEvent, subscriptionTypeTag, t]);

  const formatSubType = useCallback(
    (code: string) => {
      if (code === 'ACTIVITY') return t('biz.subscription.typeActivity');
      if (code === 'BOUNDARY_EVENT') return t('biz.subscription.typeBoundary');
      if (code === 'PROCESS_START_EVENT') return t('biz.subscription.typeStart');
      return code;
    },
    [t],
  );

  const subTypeColor = useCallback((code: string) => {
    if (code === 'ACTIVITY') return 'blue';
    if (code === 'BOUNDARY_EVENT') return 'purple';
    if (code === 'PROCESS_START_EVENT') return 'cyan';
    return 'default';
  }, []);

  const statItems = useMemo<BusinessStatItem[]>(
    () => [
      {
        key: 'total',
        label: t('biz.stats.messageTotal'),
        value: statsState.stats ? statsState.stats.total : null,
        tone: 'blue',
      },
      {
        key: 'startEvent',
        label: t('biz.stats.messageStart'),
        value: statsState.stats ? (statsState.stats.groups.startEvent ?? 0) : null,
        tone: 'cyan',
        active: startEvent,
      },
      {
        key: 'activity',
        label: t('biz.stats.messageActivity'),
        value: statsState.stats ? (statsState.stats.groups.activity ?? 0) : null,
        tone: 'violet',
        active: !startEvent,
        breakdown: statsState.stats?.states.activity,
        formatBreakdownLabel: formatSubType,
        breakdownColor: subTypeColor,
      },
    ],
    [formatSubType, startEvent, statsState.stats, subTypeColor, t],
  );

  const applyFilters = () => setApplied({ messageName, correlationKey, definitionKey, tenantId });
  const { pageRef, fillHeight } = useFillHeight();

  return (
    <div className="page page--fill" ref={pageRef} style={fillHeight ? { height: fillHeight } : undefined}>
      <PageHeader
        eyebrow={t('biz.header.eyebrow')}
        title={t('biz.message.title')}
        description={t('biz.message.description')}
        visual={<MessageSubscriptionVisual />}
        compact
        toolbar={
          <BusinessStatsBar
            items={statItems}
            loading={statsState.loading}
            partition={
              startEvent
                ? { fixedLabel: t('biz.common.partition', { id: 1 }) }
                : { partitionIds, value: effectivePartition, onChange: setPartitionId }
            }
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
        summary={t('biz.message.summary')}
        summaryNote={
          startEvent
            ? t('biz.subscription.globalNote')
            : effectivePartition != null
              ? t('biz.common.partition', { id: effectivePartition })
              : undefined
        }
        top={
          <>
            <Tabs
              className="biz-scope-tabs"
              activeKey={startEvent ? 'start' : 'activity'}
              onChange={(key) => {
                const nextStart = key === 'start';
                setStartEvent(nextStart);
                setCorrelationKey('');
                setApplied((prev) => ({ ...prev, correlationKey: '' }));
              }}
              items={[
                { key: 'start', label: t('biz.message.tabStart') },
                { key: 'activity', label: t('biz.message.tabActivity') },
              ]}
            />
            <div className="biz-filters">
              <Input
                allowClear
                prefix={<SearchOutlined />}
                placeholder={t('biz.message.filterName')}
                value={messageName}
                onChange={(e) => setMessageName(e.target.value)}
                onPressEnter={applyFilters}
                className="biz-toolbar__input"
              />
              {!startEvent && (
                <Input
                  allowClear
                  placeholder={t('biz.message.filterCorrelationKey')}
                  value={correlationKey}
                  onChange={(e) => setCorrelationKey(e.target.value)}
                  onPressEnter={applyFilters}
                  className="biz-toolbar__input"
                />
              )}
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
