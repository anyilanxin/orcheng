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
import { useCallback, useEffect, useRef, useState } from 'react';
import { App, Button, Spin } from 'antd';
import { ArrowLeftOutlined, CopyOutlined, ReloadOutlined } from '@ant-design/icons';
import { useNavigate, useParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import {
  createElementTemplatePreview,
  type TemplatePreviewHandle,
} from '@orcheng/element-template-preview';
import '@orcheng/element-template-preview/styles';
import { ErrorAlert } from '../components/ErrorAlert';
import { useFillHeight } from '../hooks/useFillHeight';
import { useThemeMode } from '../theme/ThemeModeContext';
import { RENDER_THEMES } from '../business/bpm/InstanceDiagram';
import { copyText } from '../business/bpm/format';
import { queryTemplateDetail, type TemplateRow } from '../business/queryApi';
import { deploymentText, shortType, summarizeTemplate } from '../business/templateModel';

/** 模版独立预览页：顶栏模版元信息 + 通栏预览卡片（只读 JSON / 元素图形 / 属性面板，由 @orcheng/element-template-preview 渲染） */
export default function TemplatePreviewPage() {
  const { t, i18n } = useTranslation();
  const { mode } = useThemeMode();
  const { message } = App.useApp();
  const navigate = useNavigate();
  const params = useParams<{ resourceDefinitionId: string }>();

  const resourceDefinitionId = Number(params.resourceDefinitionId);
  const validId = Number.isSafeInteger(resourceDefinitionId) && resourceDefinitionId > 0;

  const [row, setRow] = useState<TemplateRow>();
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string>();
  const stageRef = useRef<HTMLDivElement>(null);
  const previewRef = useRef<TemplatePreviewHandle | null>(null);
  // 预览组件随主题重建时需要拿到当前模版，走 ref 读取避免把模版纳入重建依赖
  const rowRef = useRef<TemplateRow | undefined>(undefined);
  rowRef.current = row;

  const notifyCopied = useCallback(() => {
    message.success(t('biz.common.copied'));
  }, [message, t]);

  const load = useCallback(() => {
    let active = true;
    setLoading(true);
    setError(undefined);
    queryTemplateDetail(resourceDefinitionId)
      .then((loaded) => {
        if (active) {
          setRow(loaded);
          setLoading(false);
        }
      })
      .catch((e) => {
        if (active) {
          setError(e instanceof Error ? e.message : String(e));
          setLoading(false);
        }
      });
    return () => {
      active = false;
    };
  }, [resourceDefinitionId]);

  useEffect(() => {
    if (!validId) {
      return undefined;
    }
    return load();
  }, [load, validId]);

  // 预览组件挂载即创建（模版到达后增量更新）；渲染配色为构造期配置，主题切换时重建
  useEffect(() => {
    const stage = stageRef.current;
    if (!stage) {
      return undefined;
    }
    const preview = createElementTemplatePreview(stage, {
      theme: mode,
      lang: i18n.language,
      rendererTheme: RENDER_THEMES[mode],
      template: rowRef.current?.content ?? null,
    });
    previewRef.current = preview;
    return () => {
      preview.destroy();
      previewRef.current = null;
    };
    // i18n.language / rowRef 的后续变化经下方两个 effect 增量下发
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mode]);

  useEffect(() => {
    previewRef.current?.setTemplate(row?.content ?? null);
  }, [row]);

  useEffect(() => {
    previewRef.current?.setLang(i18n.language);
  }, [i18n.language]);

  const summary = row ? summarizeTemplate(row) : undefined;
  const appliesTo = summary?.appliesTo.map(shortType).join(', ');
  const extendedEntries = row ? Object.entries(row.extendedData ?? {}) : [];
  const displayName = summary ? summary.name || summary.code || '-' : '';
  const initialChar = displayName.trim().slice(0, 1).toUpperCase() || 'T';
  const problem = !validId ? t('biz.template.notFound') : error;
  const { pageRef, fillHeight } = useFillHeight();

  return (
    <div
      className="page page--fill bpm-detail-page biz-template-page"
      ref={pageRef}
      style={fillHeight ? { height: fillHeight } : undefined}
    >
      <div className="bpm-detail-bar">
        <Button type="text" className="bpm-back" icon={<ArrowLeftOutlined />} onClick={() => navigate('/templates')}>
          {t('app.menu.templates')}
        </Button>

        <div className="bpm-detail-bar__main">
          <span className="bpm-deficon" aria-hidden="true">{initialChar}</span>
          <div className="bpm-detail-bar__text">
            <div className="bpm-detail-bar__title">
              <h1>{displayName || t('biz.template.previewPageTitle')}</h1>
              {summary && summary.version !== null && <b>v{summary.version}</b>}
            </div>
            {summary?.description && <div className="biz-template-page__desc">{summary.description}</div>}
            {summary && (
              <div className="bpm-detail-bar__meta">
                <span className="bpm-meta-tag">{summary.code}</span>
                <span>{t('biz.template.appliesTo')}: {appliesTo || '-'}</span>
                {summary.category && <span>{t('biz.template.category')}: {summary.category}</span>}
                <span>{t('biz.template.deployment')}: {deploymentText(row!.deploymentId)}</span>
                <span>{row!.resourceName}</span>
                {row!.tenantId && row!.tenantId !== '<default>' && (
                  <span>{t('biz.common.tenant')}: {row!.tenantId}</span>
                )}
                {extendedEntries.length > 0 && (
                  <span>
                    {t('biz.template.extendedData')}: {extendedEntries.map(([key, value]) => `${key}=${value}`).join('; ')}
                  </span>
                )}
                <span className="bpm-detail-bar__id">
                  <code>#{row!.resourceDefinitionId}</code>
                  <button
                    type="button"
                    className="bpm-copy-btn"
                    title={t('biz.bpm.copy')}
                    aria-label={t('biz.bpm.copy')}
                    onClick={() => copyText(String(row!.resourceDefinitionId), notifyCopied)}
                  >
                    <CopyOutlined />
                  </button>
                </span>
              </div>
            )}
          </div>
        </div>

        <div className="bpm-detail-bar__actions">
          <Button icon={<ReloadOutlined />} loading={loading} onClick={() => { load(); }}>
            {t('biz.common.refresh')}
          </Button>
        </div>
      </div>

      <div className="biz-template-preview">
        <div className="biz-template-preview__stage" ref={stageRef} />
        {loading && !row && (
          <div className="biz-template-preview__state">
            <Spin size="large" description={t('app.common.loading')}>
              <div style={{ width: 160, height: 48 }} />
            </Spin>
          </div>
        )}
        {problem && (
          <div className="biz-template-preview__state biz-template-preview__state--error">
            <ErrorAlert message={problem} />
          </div>
        )}
      </div>
    </div>
  );
}
