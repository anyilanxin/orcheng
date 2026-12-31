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
import { useMemo, useState } from 'react';
import { App, Button, Input, Tag, Typography } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { EyeOutlined, ReloadOutlined, SearchOutlined } from '@ant-design/icons';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router-dom';
import BusinessStatsBar, { type BusinessStatItem } from '../business/BusinessStatsBar';
import { TemplateCatalogVisual } from '../business/BusinessHeroVisuals';
import { useBusinessStats } from '../business/useBusinessStats';
import { queryTemplates, type TemplateRow } from '../business/queryApi';
import { deploymentText, shortType, summarizeTemplate } from '../business/templateModel';
import { useCursorPage } from '../business/useCursorPage';
import { useFillHeight } from '../hooks/useFillHeight';
import { ErrorAlert } from '../components/ErrorAlert';
import PageHeader from '../components/PageHeader';
import BusinessTable from '../business/BusinessTable';

/** 模版体量小且行含完整 JSON，页尺寸取大一些（引擎上限 200） */
const TEMPLATE_PAGE_SIZE = 100;

/** 模版管理：引擎已部署模版列表（全局资源，资源定义 id 倒序 cursor 分页），点击「预览」进入独立预览页 */
export default function TemplatesPage() {
  const { t } = useTranslation();
  const { message } = App.useApp();
  const navigate = useNavigate();
  const copyFeedback = { tooltips: false, onCopy: () => message.success(t('biz.common.copied')) };
  const [keyword, setKeyword] = useState('');
  const [tenantId, setTenantId] = useState('');
  const [appliedTenant, setAppliedTenant] = useState('');

  const pager = useCursorPage({
    build: (after) => ({
      afterResourceDefinitionId: after,
      limit: TEMPLATE_PAGE_SIZE,
      tenantId: appliedTenant || undefined,
    }),
    fetcher: queryTemplates,
    filterKey: appliedTenant,
  });
  const statsState = useBusinessStats({ domain: 'template' });

  // 引擎模版查询仅支持租户过滤：关键字在当前页已加载行内按模版名称/编码/资源名筛选
  const normalizedKeyword = keyword.trim().toLowerCase();
  const rows = useMemo(() => {
    if (!normalizedKeyword) return pager.rows;
    return pager.rows.filter((row) => {
      const summary = summarizeTemplate(row);
      return [summary.code, summary.name, row.resourceName].some((value) =>
        value.toLowerCase().includes(normalizedKeyword),
      );
    });
  }, [pager.rows, normalizedKeyword]);

  const columns = useMemo<ColumnsType<TemplateRow>>(
    () => [
      {
        title: t('biz.template.id'),
        dataIndex: 'resourceDefinitionId',
        key: 'resourceDefinitionId',
        width: 190,
        fixed: 'left',
        /* ID 为 16 位长整型，单元格内放不下原生省略；copyable 图标随文本尾部（流程定义页同款） */
        render: (value: number) => <Typography.Text copyable={{ text: String(value), ...copyFeedback }}>{value}</Typography.Text>,
      },
      {
        title: t('biz.template.name'),
        key: 'name',
        width: 220,
        render: (_, row) => {
          const name = summarizeTemplate(row).name || '-';
          return (
            <Typography.Text style={{ maxWidth: 200 }} ellipsis={{ tooltip: name }}>
              {name}
            </Typography.Text>
          );
        },
      },
      {
        title: t('biz.template.code'),
        key: 'code',
        width: 300,
        render: (_, row) => {
          const code = summarizeTemplate(row).code || '-';
          return (
            <Typography.Text style={{ maxWidth: 270 }} ellipsis={{ tooltip: code }} copyable={{ text: code, ...copyFeedback }}>
              {code}
            </Typography.Text>
          );
        },
      },
      {
        title: t('biz.template.version'),
        key: 'version',
        width: 84,
        render: (_, row) => {
          const version = summarizeTemplate(row).version;
          return version === null ? '-' : <Tag color="blue">v{version}</Tag>;
        },
      },
      {
        title: t('biz.template.appliesTo'),
        key: 'appliesTo',
        width: 260,
        render: (_, row) => {
          const appliesTo = summarizeTemplate(row).appliesTo.map(shortType);
          if (!appliesTo.length) return '-';
          const text = appliesTo.join(', ');
          return (
            <Typography.Text style={{ maxWidth: 240 }} ellipsis={{ tooltip: text }}>
              {text}
            </Typography.Text>
          );
        },
      },
      {
        title: t('biz.template.category'),
        key: 'category',
        width: 110,
        render: (_, row) => summarizeTemplate(row).category || '-',
      },
      {
        title: t('biz.template.deployment'),
        dataIndex: 'deploymentId',
        key: 'deploymentId',
        width: 170,
        render: (value: number) => deploymentText(value),
      },
      {
        title: t('biz.template.resourceName'),
        dataIndex: 'resourceName',
        key: 'resourceName',
        width: 220,
        render: (value: string) => (
          <Typography.Text style={{ maxWidth: 200 }} ellipsis={{ tooltip: value }}>
            {value}
          </Typography.Text>
        ),
      },
      {
        title: t('biz.common.tenant'),
        dataIndex: 'tenantId',
        key: 'tenantId',
        width: 110,
        render: (value: string | null) => value || '-',
      },
      {
        title: t('biz.common.actions'),
        key: 'actions',
        width: 100,
        fixed: 'right',
        render: (_, row) => (
          <Button
            type="link"
            size="small"
            icon={<EyeOutlined />}
            onClick={() => navigate(`/templates/${row.resourceDefinitionId}`)}
          >
            {t('biz.template.preview')}
          </Button>
        ),
      },
    ],
    // copyFeedback 每次渲染新建对象，不进依赖（t 稳定；navigate 身份稳定）
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [t],
  );

  const statItems = useMemo<BusinessStatItem[]>(
    () => [
      {
        key: 'total',
        label: t('biz.stats.templateTotal'),
        value: statsState.stats ? (statsState.stats.groups.total ?? statsState.stats.total) : null,
        tone: 'violet',
      },
      {
        key: 'loaded',
        label: t('biz.stats.templatePageLoaded'),
        value: rows.length,
        tone: 'cyan',
      },
    ],
    [rows.length, statsState.stats, t],
  );

  const { pageRef, fillHeight } = useFillHeight();

  return (
    <div className="page page--fill" ref={pageRef} style={fillHeight ? { height: fillHeight } : undefined}>
      <PageHeader
        eyebrow={t('biz.header.eyebrow')}
        title={t('biz.template.title')}
        description={t('biz.template.description')}
        visual={<TemplateCatalogVisual />}
        compact
        toolbar={
          <BusinessStatsBar
            items={statItems}
            loading={statsState.loading}
            partition={{ fixedLabel: t('biz.common.partition', { id: 1 }) }}
          />
        }
      />
      {pager.error && <ErrorAlert message={pager.error} />}
      <BusinessTable
        rowKey="resourceDefinitionId"
        columns={columns}
        dataSource={rows}
        loading={pager.loading}
        pager={pager}
        emptyText={t('biz.common.empty')}
        summary={t('biz.template.summary')}
        summaryNote={t('biz.template.globalNote')}
        top={
          <div className="biz-filters">
            <Input
              allowClear
              prefix={<SearchOutlined />}
              placeholder={t('biz.template.filterKeyword')}
              value={keyword}
              onChange={(e) => setKeyword(e.target.value)}
              className="biz-toolbar__input"
            />
            <Input
              allowClear
              placeholder={t('biz.common.filterTenant')}
              value={tenantId}
              onChange={(e) => setTenantId(e.target.value)}
              onPressEnter={() => setAppliedTenant(tenantId.trim())}
              className="biz-toolbar__input"
            />
            <Button
              type="primary"
              icon={<SearchOutlined />}
              onClick={() => setAppliedTenant(tenantId.trim())}
            >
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
        }
      />
    </div>
  );
}
