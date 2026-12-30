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
import type { TemplateRow } from './queryApi';

/** 模版 JSON 中用于列表与预览页头栏展示的摘要字段（解析失败为空摘要，原始内容仍可在预览页查看） */
export interface TemplateSummary {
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

export function summarizeTemplate(row: TemplateRow): TemplateSummary {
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
export function deploymentText(deploymentId: number): string {
  return deploymentId > 0 ? String(deploymentId) : '-';
}

/** 去掉 bpmn: 前缀后的元素类型名（适用元素展示用） */
export function shortType(type: string): string {
  return type.replace(/^bpmn:/, '');
}
