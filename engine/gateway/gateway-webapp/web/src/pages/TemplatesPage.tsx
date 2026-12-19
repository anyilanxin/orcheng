/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
import { useMemo, useState } from 'react';
import { App, Button, Descriptions, Drawer, Input, Tag, Typography } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { EyeOutlined, ReloadOutlined, SearchOutlined } from '@ant-design/icons';
import { useTranslation } from 'react-i18next';
import { DefinitionFlowVisual } from '../business/BusinessHeroVisuals';
import { queryTemplates, type TemplateRow } from '../business/queryApi';
import { useCursorPage } from '../business/useCursorPage';
import { useFillHeight } from '../hooks/useFillHeight';
import { ErrorAlert } from '../components/ErrorAlert';
import PageHeader from '../components/PageHeader';
import BusinessTable from '../business/BusinessTable';

/** 模版体量小且行含完整 JSON，页尺寸取大一些（引擎上限 200） */
const TEMPLATE_PAGE_SIZE = 100;

/** 模版 JSON 中用于列表展示的摘要字段（解析失败为空摘要，原始内容仍可在详情中查看） */
interface TemplateSummary {
  code: string;
  name: string;
  description: string;
  /** 模版 JSON 自身的 version（建模器按 (id, version) 区分模版版本；引擎资源版本字段当前不分配） */
  version: number | null;
  appliesTo: string[];
  category: string;
}

const EMPTY_SUMMARY: TemplateSummary = {
  code: '',
  name: '',
  description: '',
  version: null,
  appliesTo: [],
  category: '',
};

function summarize(row: TemplateRow): TemplateSummary {
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(row.content) as Record<string, unknown>;
  } catch {
    return EMPTY_SUMMARY;
  }
  if (!parsed || typeof parsed !== 'object') return EMPTY_SUMMARY;
  const category = parsed.category as { name?: unknown } | undefined;
  return {
    code: typeof parsed.id === 'string' ? parsed.id : '',
    name: typeof parsed.name === 'string' ? parsed.name : '',
    description: typeof parsed.description === 'string' ? parsed.description : '',
    version: typeof parsed.version === 'number' && Number.isFinite(parsed.version) ? parsed.version : null,
    appliesTo: Array.isArray(parsed.appliesTo)
      ? parsed.appliesTo.filter((value): value is string => typeof value === 'string')
      : [],
    category: typeof category?.name === 'string' ? category.name : '',
  };
}

/** 部署 ID 展示：引擎早期资源定义未回填部署归属（-1），显示为 - */
function deploymentText(deploymentId: number): string {
  return deploymentId > 0 ? String(deploymentId) : '-';
}

/** 模版 JSON 格式化展示；非法 JSON 返回 null（抽屉降级展示原文） */
function prettyJson(content: string): string | null {
  try {
    return JSON.stringify(JSON.parse(content), null, 2);
  } catch {
    return null;
  }
}

/** 去掉 bpmn: 前缀后的元素类型名（适用元素列展示用） */
function shortType(type: string): string {
  return type.replace(/^bpmn:/, '');
}

/** 模版管理（查看）：引擎已部署模版列表（全局资源，资源定义 id 倒序 cursor 分页）+ 详情抽屉（摘要 + 模版 JSON） */
export default function TemplatesPage() {
  const { t } = useTranslation();
  const { message } = App.useApp();
  const copyFeedback = { tooltips: false, onCopy: () => message.success(t('biz.common.copied')) };
  const [keyword, setKeyword] = useState('');
  const [tenantId, setTenantId] = useState('');
  const [appliedTenant, setAppliedTenant] = useState('');
  const [detail, setDetail] = useState<TemplateRow | null>(null);
  const [detailOpen, setDetailOpen] = useState(false);

  const pager = useCursorPage({
    build: (after) => ({
      afterResourceDefinitionId: after,
      limit: TEMPLATE_PAGE_SIZE,
      tenantId: appliedTenant || undefined,
    }),
    fetcher: queryTemplates,
    filterKey: appliedTenant,
  });

  // 引擎模版查询仅支持租户过滤：关键字在当前页已加载行内按模版名称/编码/资源名筛选
  const normalizedKeyword = keyword.trim().toLowerCase();
  const rows = useMemo(() => {
    if (!normalizedKeyword) return pager.rows;
    return pager.rows.filter((row) => {
      const summary = summarize(row);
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
          const name = summarize(row).name || '-';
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
          const code = summarize(row).code || '-';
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
          const version = summarize(row).version;
          return version === null ? '-' : <Tag color="blue">v{version}</Tag>;
        },
      },
      {
        title: t('biz.template.appliesTo'),
        key: 'appliesTo',
        width: 260,
        render: (_, row) => {
          const appliesTo = summarize(row).appliesTo.map(shortType);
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
        render: (_, row) => summarize(row).category || '-',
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
        width: 90,
        fixed: 'right',
        render: (_, row) => (
          <Button
            type="link"
            size="small"
            icon={<EyeOutlined />}
            onClick={() => {
              setDetail(row);
              setDetailOpen(true);
            }}
          >
            {t('biz.common.view')}
          </Button>
        ),
      },
    ],
    // copyFeedback 每次渲染新建对象，不进依赖（t 稳定）
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [t],
  );

  const { pageRef, fillHeight } = useFillHeight();
  const summary = detail ? summarize(detail) : EMPTY_SUMMARY;
  const formatted = detail ? prettyJson(detail.content) : null;
  const extendedEntries = detail ? Object.entries(detail.extendedData ?? {}) : [];

  return (
    <div className="page page--fill" ref={pageRef} style={fillHeight ? { height: fillHeight } : undefined}>
      <PageHeader
        eyebrow={t('biz.header.eyebrow')}
        title={t('biz.template.title')}
        description={t('biz.template.description')}
        visual={<DefinitionFlowVisual />}
        compact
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
            <Button icon={<ReloadOutlined />} onClick={pager.refresh}>
              {t('biz.common.refresh')}
            </Button>
          </div>
        }
      />
      <Drawer
        open={detailOpen}
        onClose={() => setDetailOpen(false)}
        width={720}
        title={t('biz.template.detailTitle')}
        destroyOnClose
      >
        {detail && (
          <>
            {/* 长 ID / 编码 / 资源名独占整行（span 2），避免两列布局下从中间折行 */}
            <Descriptions
              size="small"
              column={2}
              items={[
                {
                  key: 'id',
                  label: t('biz.template.id'),
                  span: 2,
                  children: (
                    <Typography.Text copyable={{ text: String(detail.resourceDefinitionId), ...copyFeedback }}>
                      {detail.resourceDefinitionId}
                    </Typography.Text>
                  ),
                },
                {
                  key: 'deployment',
                  label: t('biz.template.deployment'),
                  span: 2,
                  children:
                    detail.deploymentId > 0 ? (
                      <Typography.Text copyable={{ text: String(detail.deploymentId), ...copyFeedback }}>
                        {detail.deploymentId}
                      </Typography.Text>
                    ) : (
                      deploymentText(detail.deploymentId)
                    ),
                },
                { key: 'code', label: t('biz.template.code'), span: 2, children: summary.code || '-' },
                { key: 'name', label: t('biz.template.name'), children: summary.name || '-' },
                {
                  key: 'version',
                  label: t('biz.template.version'),
                  children: summary.version === null ? '-' : <Tag color="blue">v{summary.version}</Tag>,
                },
                { key: 'category', label: t('biz.template.category'), children: summary.category || '-' },
                { key: 'tenant', label: t('biz.common.tenant'), children: detail.tenantId || '-' },
                {
                  key: 'appliesTo',
                  label: t('biz.template.appliesTo'),
                  span: 2,
                  children: summary.appliesTo.length ? summary.appliesTo.map(shortType).join(', ') : '-',
                },
                { key: 'resourceName', label: t('biz.template.resourceName'), span: 2, children: detail.resourceName },
                {
                  key: 'extended',
                  label: t('biz.template.extendedData'),
                  span: 2,
                  children: extendedEntries.length
                    ? extendedEntries.map(([key, value]) => `${key}=${value}`).join('; ')
                    : '-',
                },
              ]}
            />
            {summary.description && <p className="biz-template-description">{summary.description}</p>}
            <div className="biz-detail__section">
              {t('biz.template.jsonSection')}
              {formatted && (
                <Typography.Text
                  copyable={{ text: formatted, ...copyFeedback }}
                  className="biz-template-json__copy"
                />
              )}
            </div>
            {!formatted && <ErrorAlert message={t('biz.template.jsonInvalid')} />}
            <pre className="biz-template-json">{formatted ?? detail.content}</pre>
          </>
        )}
      </Drawer>
    </div>
  );
}
