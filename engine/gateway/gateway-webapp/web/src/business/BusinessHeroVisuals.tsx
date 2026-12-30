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
import {
  ApiOutlined,
  CheckCircleOutlined,
  ClockCircleOutlined,
  DatabaseOutlined,
  LayoutOutlined,
  MailOutlined,
  SendOutlined,
  SoundOutlined,
  UserOutlined,
} from '@ant-design/icons';
import { useTranslation } from 'react-i18next';

/**
 * 流程定义监管 hero 动画（概念示意死数据）：
 * 迷你 BPMN 蓝图（开始 → 任务 → 排他网关分支 → 结束）置上半区，底部独立留白区放浮动徽章零遮挡。
 */
export function DefinitionFlowVisual() {
  const { t } = useTranslation();
  return (
    <div className="biz-hero-visual biz-hero-visual--def" aria-hidden="true">
      <svg viewBox="0 0 360 108">
        <defs>
          <linearGradient id="biz-def-grad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#78c8ff" />
            <stop offset="1" stopColor="#3778f6" />
          </linearGradient>
          <path id="biz-def-p1" d="M36 38 L78 38" />
          <path id="biz-def-p2" d="M146 38 L180 38" />
          <path id="biz-def-p3" d="M203 29 C218 17 232 16 248 16" />
          <path id="biz-def-p4" d="M203 47 C218 59 232 60 248 60" />
          <path id="biz-def-p5" d="M304 16 C320 16 328 24 333 30" />
          <path id="biz-def-p6" d="M304 60 C320 60 328 52 333 46" />
        </defs>
        <g className="biz-hv-links">
          <use href="#biz-def-p1" />
          <use href="#biz-def-p2" />
          <use href="#biz-def-p3" />
          <use href="#biz-def-p4" />
          <use href="#biz-def-p5" />
          <use href="#biz-def-p6" />
        </g>
        <g className="biz-hv-flows">
          <use href="#biz-def-p1" />
          <use href="#biz-def-p2" />
          <use href="#biz-def-p3" />
          <use href="#biz-def-p4" />
          <use href="#biz-def-p5" />
          <use href="#biz-def-p6" />
        </g>
        {/* 开始事件 */}
        <circle className="biz-hv-pulse biz-hv-pulse--green" cx="26" cy="38" r="10" />
        <circle className="biz-hv-node biz-hv-node--start" cx="26" cy="38" r="10" />
        <polygon className="biz-hv-start-tri" points="23,33 31,38 23,43" />
        {/* 主任务节点 */}
        <rect className="biz-hv-node biz-hv-node--task" x="78" y="23" width="68" height="30" rx="7" />
        <text className="biz-hv-label" x="112" y="41" textAnchor="middle">BPMN Task</text>
        {/* 排他网关菱形 */}
        <polygon className="biz-hv-node biz-hv-node--gw" points="194,24 208,38 194,52 180,38" />
        <path className="biz-hv-gw-x" d="M190 34 L198 42 M198 34 L190 42" />
        {/* 分支双任务 */}
        <rect className="biz-hv-node biz-hv-node--branch" x="248" y="4" width="56" height="24" rx="6" />
        <text className="biz-hv-label biz-hv-label--sm" x="276" y="19" textAnchor="middle">Approve</text>
        <rect className="biz-hv-node biz-hv-node--branch" x="248" y="48" width="56" height="24" rx="6" />
        <text className="biz-hv-label biz-hv-label--sm" x="276" y="63" textAnchor="middle">Notify</text>
        {/* 结束事件 */}
        <circle className="biz-hv-node biz-hv-node--end" cx="340" cy="38" r="10" />
        <circle className="biz-hv-end-inner" cx="340" cy="38" r="4.5" />
        {/* 流动令牌粒子 */}
        <circle className="biz-hv-particle" r="2.8">
          <animateMotion dur="2.0s" repeatCount="indefinite"><mpath href="#biz-def-p1" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--cyan" r="2.8">
          <animateMotion dur="1.8s" begin=".5s" repeatCount="indefinite"><mpath href="#biz-def-p2" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle" r="2.8">
          <animateMotion dur="2.1s" begin=".9s" repeatCount="indefinite"><mpath href="#biz-def-p3" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--violet" r="2.8">
          <animateMotion dur="2.3s" begin=".3s" repeatCount="indefinite"><mpath href="#biz-def-p4" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--green" r="2.6">
          <animateMotion dur="1.9s" begin="1.1s" repeatCount="indefinite"><mpath href="#biz-def-p5" /></animateMotion>
        </circle>
      </svg>
      <span className="biz-hv-badge biz-hv-badge--def">
        <i className="live-dot" />
        {t('biz.visuals.definitionBadge')}
      </span>
    </div>
  );
}

/**
 * 模版管理 hero 动画（概念示意死数据）：
 * 左侧模版定义卡（字段槽位依次扫光）经字段绑定曲线分发至右侧三类 BPMN 元素槽（错峰激活呼吸），底部独立徽章零遮挡。
 */
export function TemplateCatalogVisual() {
  const { t } = useTranslation();
  return (
    <div className="biz-hero-visual biz-hero-visual--tpl" aria-hidden="true">
      <svg viewBox="0 0 360 108">
        <defs>
          <linearGradient id="biz-tpl-grad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#8a76df" />
            <stop offset="1" stopColor="#35b6c6" />
          </linearGradient>
          <path id="biz-tpl-p1" d="M148 20 C182 20 202 16 234 16" />
          <path id="biz-tpl-p2" d="M148 44 L234 44" />
          <path id="biz-tpl-p3" d="M148 68 C182 68 202 72 234 72" />
        </defs>
        <g className="biz-hv-links">
          <use href="#biz-tpl-p1" />
          <use href="#biz-tpl-p2" />
          <use href="#biz-tpl-p3" />
        </g>
        <g className="biz-hv-flows biz-hv-flows--tpl">
          <use href="#biz-tpl-p1" />
          <use href="#biz-tpl-p2" />
          <use href="#biz-tpl-p3" />
        </g>
        <circle className="biz-hv-anchor" cx="148" cy="20" r="2.5" />
        <circle className="biz-hv-anchor" cx="148" cy="44" r="2.5" />
        <circle className="biz-hv-anchor" cx="148" cy="68" r="2.5" />
        <circle className="biz-hv-particle biz-hv-particle--violet" r="2.6">
          <animateMotion dur="2.2s" repeatCount="indefinite"><mpath href="#biz-tpl-p1" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--cyan" r="2.6">
          <animateMotion dur="1.9s" begin=".6s" repeatCount="indefinite"><mpath href="#biz-tpl-p2" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--violet" r="2.6">
          <animateMotion dur="2.4s" begin="1.1s" repeatCount="indefinite"><mpath href="#biz-tpl-p3" /></animateMotion>
        </circle>
      </svg>
      <div className="biz-hv-tpl-card">
        <div className="biz-hv-tpl-card__head">
          <span className="biz-hv-tpl-card__icon"><LayoutOutlined /></span>
          <strong>http-request</strong>
          <em>v3</em>
        </div>
        <div className="biz-hv-tpl-card__field" style={{ animationDelay: '0s' }}>
          <span>url</span><i style={{ width: '68%' }} />
        </div>
        <div className="biz-hv-tpl-card__field" style={{ animationDelay: '.7s' }}>
          <span>method</span><i style={{ width: '44%' }} />
        </div>
        <div className="biz-hv-tpl-card__field" style={{ animationDelay: '1.4s' }}>
          <span>headers</span><i style={{ width: '56%' }} />
        </div>
      </div>
      <div className="biz-hv-tpl-target" style={{ top: 4, animationDelay: '0s' }}>
        <span className="biz-hv-tpl-target__icon"><ApiOutlined /></span>
        <span>Service Task</span>
      </div>
      <div className="biz-hv-tpl-target" style={{ top: 32, animationDelay: '.7s' }}>
        <span className="biz-hv-tpl-target__icon"><UserOutlined /></span>
        <span>User Task</span>
      </div>
      <div className="biz-hv-tpl-target" style={{ top: 60, animationDelay: '1.4s' }}>
        <span className="biz-hv-tpl-target__icon"><SendOutlined /></span>
        <span>Notify</span>
      </div>
      <span className="biz-hv-badge biz-hv-badge--tpl">
        <i className="live-dot" />
        {t('biz.visuals.templateBadge')}
      </span>
    </div>
  );
}

/**
 * 流程实例监控 hero 动画（概念示意死数据）：
 * 上轨运行中实例步进流转（完成→激活→待续），下轨引线接入高对比 HISTORY CF 归档库卡片。
 */
export function InstanceTraceVisual() {
  const { t } = useTranslation();
  return (
    <div className="biz-hero-visual biz-hero-visual--inst" aria-hidden="true">
      <svg viewBox="0 0 360 108">
        <defs>
          <linearGradient id="biz-inst-grad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#35c194" />
            <stop offset="1" stopColor="#3778f6" />
          </linearGradient>
          <path id="biz-inst-run1" d="M76 22 L136 22" />
          <path id="biz-inst-run2" d="M198 22 L264 22" />
          <path id="biz-inst-arch" d="M168 36 C168 64 182 78 208 78" />
        </defs>
        <g className="biz-hv-links">
          <use href="#biz-inst-run1" />
          <use href="#biz-inst-run2" />
          <use href="#biz-inst-arch" />
        </g>
        <g className="biz-hv-flows biz-hv-flows--inst">
          <use href="#biz-inst-run1" />
          <use href="#biz-inst-run2" />
          <use href="#biz-inst-arch" />
        </g>
        <circle className="biz-hv-particle biz-hv-particle--green" r="2.8">
          <animateMotion dur="2.0s" repeatCount="indefinite"><mpath href="#biz-inst-run1" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle" r="2.8">
          <animateMotion dur="2.1s" begin=".6s" repeatCount="indefinite"><mpath href="#biz-inst-run2" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--violet" r="2.8">
          <animateMotion dur="2.5s" begin=".4s" repeatCount="indefinite"><mpath href="#biz-inst-arch" /></animateMotion>
        </circle>
      </svg>
      <div className="biz-hv-pill biz-hv-pill--done" style={{ left: 10, top: 8 }}>
        <CheckCircleOutlined />
        <span>Start</span>
      </div>
      <div className="biz-hv-pill biz-hv-pill--active" style={{ left: 134, top: 8 }}>
        <i className="live-dot" />
        <span>Active</span>
      </div>
      <div className="biz-hv-pill biz-hv-pill--pending" style={{ left: 262, top: 8 }}>
        <span>Next</span>
      </div>
      <div className="biz-hv-archive-box">
        <span className="biz-hv-archive-box__icon"><DatabaseOutlined /></span>
        <span className="biz-hv-archive-box__meta">
          <strong>HISTORY CF</strong>
          <small>{t('biz.visuals.archiveCaption')}</small>
        </span>
      </div>
      <span className="biz-hv-badge biz-hv-badge--left">
        <i className="live-dot" />
        {t('biz.visuals.instanceBadge')}
      </span>
    </div>
  );
}

/**
 * 用户任务监控 hero 动画（概念示意死数据）：
 * 左侧待办/处理中任务卡片经流线派发至右侧办理人审批卡。
 */
export function UserTaskVisual() {
  const { t } = useTranslation();
  return (
    <div className="biz-hero-visual biz-hero-visual--task" aria-hidden="true">
      <svg viewBox="0 0 360 108">
        <defs>
          <path id="biz-task-p1" d="M156 23 C190 23 206 40 232 48" />
          <path id="biz-task-p2" d="M156 85 C190 85 206 66 232 58" />
        </defs>
        <g className="biz-hv-links">
          <use href="#biz-task-p1" />
          <use href="#biz-task-p2" />
        </g>
        <g className="biz-hv-flows">
          <use href="#biz-task-p1" />
          <use href="#biz-task-p2" />
        </g>
        <circle className="biz-hv-particle" r="2.8">
          <animateMotion dur="2.1s" repeatCount="indefinite"><mpath href="#biz-task-p1" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--cyan" r="2.8">
          <animateMotion dur="2.3s" begin=".8s" repeatCount="indefinite"><mpath href="#biz-task-p2" /></animateMotion>
        </circle>
      </svg>
      <div className="biz-hv-task-card biz-hv-task-card--top">
        <span className="biz-hv-dot biz-hv-dot--blue" />
        <span className="biz-hv-task-card__body">
          <strong>order-approve</strong>
          <small>ACTIVE</small>
        </span>
      </div>
      <div className="biz-hv-task-card biz-hv-task-card--bottom">
        <span className="biz-hv-dot biz-hv-dot--gold" />
        <span className="biz-hv-task-card__body">
          <strong>finance-audit</strong>
          <small>PENDING</small>
        </span>
      </div>
      <div className="biz-hv-assignee">
        <span className="biz-hv-assignee__avatar"><UserOutlined /><i /></span>
        <span className="biz-hv-assignee__meta">
          <strong>Assignee</strong>
          <small>{t('biz.visuals.taskBadge')}</small>
        </span>
      </div>
    </div>
  );
}

/**
 * Job 监控 hero 动画（概念示意死数据）：
 * 左侧分区 Job 队列泳道经调度曲线汇聚至右侧 Job Worker 执行器卡片，底部徽章独立不遮挡。
 */
export function JobQueueVisual() {
  const { t } = useTranslation();
  return (
    <div className="biz-hero-visual biz-hero-visual--job" aria-hidden="true">
      <svg viewBox="0 0 360 108">
        <defs>
          <path id="biz-job-p1" d="M148 20 C180 20 194 30 214 34" />
          <path id="biz-job-p2" d="M148 52 C180 52 194 42 214 38" />
          <path id="biz-job-p3" d="M148 84 C180 84 196 54 214 42" />
        </defs>
        <g className="biz-hv-links">
          <use href="#biz-job-p1" />
          <use href="#biz-job-p2" />
          <use href="#biz-job-p3" />
        </g>
        <g className="biz-hv-flows">
          <use href="#biz-job-p1" />
          <use href="#biz-job-p2" />
          <use href="#biz-job-p3" />
        </g>
        <circle className="biz-hv-particle" r="2.8">
          <animateMotion dur="1.9s" repeatCount="indefinite"><mpath href="#biz-job-p1" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--cyan" r="2.8">
          <animateMotion dur="2.2s" begin=".5s" repeatCount="indefinite"><mpath href="#biz-job-p2" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--violet" r="2.8">
          <animateMotion dur="2.4s" begin=".9s" repeatCount="indefinite"><mpath href="#biz-job-p3" /></animateMotion>
        </circle>
      </svg>
      <div className="biz-hv-job-lane" style={{ top: 8 }}>
        <i className="biz-hv-dot biz-hv-dot--blue" />
        <span>payment-sync</span>
        <em>×3</em>
      </div>
      <div className="biz-hv-job-lane" style={{ top: 40 }}>
        <i className="biz-hv-dot biz-hv-dot--green" />
        <span>stock-lock</span>
        <em>×2</em>
      </div>
      <div className="biz-hv-job-lane" style={{ top: 72 }}>
        <i className="biz-hv-dot biz-hv-dot--gold" />
        <span>mail-notify</span>
        <em>×1</em>
      </div>
      <div className="biz-hv-job-worker">
        <span className="biz-hv-job-worker__icon"><ApiOutlined /><i /></span>
        <span className="biz-hv-job-worker__meta">
          <strong>Job Worker</strong>
          <small>{t('biz.visuals.jobWorkerCaption')}</small>
        </span>
      </div>
      <span className="biz-hv-badge biz-hv-badge--job">
        <i className="live-dot" />
        {t('biz.visuals.jobBadge')}
      </span>
    </div>
  );
}

/**
 * 消息订阅监控 hero 动画（概念示意死数据）：
 * 左侧消息信封脉冲节点经关联键双流线分发至右侧 Start / Catch 双接收槽，底部徽章独立不遮挡。
 */
export function MessageSubscriptionVisual() {
  const { t } = useTranslation();
  return (
    <div className="biz-hero-visual biz-hero-visual--msg" aria-hidden="true">
      <svg viewBox="0 0 360 108">
        <defs>
          <linearGradient id="biz-msg-grad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#35b6c6" />
            <stop offset="1" stopColor="#3778f6" />
          </linearGradient>
          <path id="biz-msg-p1" d="M84 44 C132 44 168 22 222 22" />
          <path id="biz-msg-p2" d="M84 44 C132 44 168 62 222 62" />
        </defs>
        <g className="biz-hv-links">
          <use href="#biz-msg-p1" />
          <use href="#biz-msg-p2" />
        </g>
        <g className="biz-hv-flows biz-hv-flows--msg">
          <use href="#biz-msg-p1" />
          <use href="#biz-msg-p2" />
        </g>
        <circle className="biz-hv-msg-pulse" cx="56" cy="44" r="24" />
        <circle className="biz-hv-particle biz-hv-particle--cyan" r="2.8">
          <animateMotion dur="2.0s" repeatCount="indefinite"><mpath href="#biz-msg-p1" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle" r="2.8">
          <animateMotion dur="2.3s" begin=".6s" repeatCount="indefinite"><mpath href="#biz-msg-p2" /></animateMotion>
        </circle>
        <circle className="biz-hv-anchor biz-hv-anchor--msg" cx="84" cy="44" r="2.6" />
      </svg>
      <div className="biz-hv-msg-source">
        <span className="biz-hv-msg-source__icon"><MailOutlined /></span>
        <small>Message</small>
      </div>
      <div className="biz-hv-route-chip" style={{ left: 132, top: 32 }}>key</div>
      <div className="biz-hv-sub-slot biz-hv-sub-slot--msg" style={{ top: 8, animationDelay: '0s' }}>
        <span className="biz-hv-dot biz-hv-dot--cyan" />
        <strong>Start</strong>
        <em>CF 47</em>
      </div>
      <div className="biz-hv-sub-slot biz-hv-sub-slot--msg" style={{ top: 48, animationDelay: '.9s' }}>
        <span className="biz-hv-dot biz-hv-dot--blue" />
        <strong>Catch</strong>
        <em>CF 105</em>
      </div>
      <span className="biz-hv-badge biz-hv-badge--left">
        <i className="live-dot" />
        {t('biz.visuals.messageBadge')}
      </span>
    </div>
  );
}

/**
 * 信号订阅监控 hero 动画（概念示意死数据）：
 * 左侧信号发射塔双涟漪环扇出 3 条广播曲线至右侧三订阅节点错峰呼吸，底部徽章独立不遮挡。
 */
export function SignalBroadcastVisual() {
  const { t } = useTranslation();
  return (
    <div className="biz-hero-visual biz-hero-visual--sig" aria-hidden="true">
      <svg viewBox="0 0 360 108">
        <defs>
          <linearGradient id="biz-sig-grad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#8a76df" />
            <stop offset="1" stopColor="#35c194" />
          </linearGradient>
          <path id="biz-sig-p1" d="M84 44 C132 44 166 16 222 16" />
          <path id="biz-sig-p2" d="M84 44 L222 44" />
          <path id="biz-sig-p3" d="M84 44 C132 44 166 72 222 72" />
        </defs>
        <circle className="biz-hv-sig-ripple biz-hv-sig-ripple--1" cx="56" cy="44" r="18" />
        <circle className="biz-hv-sig-ripple biz-hv-sig-ripple--2" cx="56" cy="44" r="18" />
        <g className="biz-hv-links">
          <use href="#biz-sig-p1" />
          <use href="#biz-sig-p2" />
          <use href="#biz-sig-p3" />
        </g>
        <g className="biz-hv-flows biz-hv-flows--sig">
          <use href="#biz-sig-p1" />
          <use href="#biz-sig-p2" />
          <use href="#biz-sig-p3" />
        </g>
        <circle className="biz-hv-particle biz-hv-particle--violet" r="2.6">
          <animateMotion dur="2.0s" repeatCount="indefinite"><mpath href="#biz-sig-p1" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--green" r="2.6">
          <animateMotion dur="1.8s" begin=".4s" repeatCount="indefinite"><mpath href="#biz-sig-p2" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle biz-hv-particle--violet" r="2.6">
          <animateMotion dur="2.2s" begin=".8s" repeatCount="indefinite"><mpath href="#biz-sig-p3" /></animateMotion>
        </circle>
      </svg>
      <div className="biz-hv-sig-tower">
        <span className="biz-hv-sig-tower__icon"><SoundOutlined /></span>
        <small>Signal</small>
      </div>
      <div className="biz-hv-sub-slot biz-hv-sub-slot--sig" style={{ top: 4, animationDelay: '0s' }}>
        <span className="biz-hv-dot biz-hv-dot--violet" />
        <strong>Start</strong>
        <em>CF 50</em>
      </div>
      <div className="biz-hv-sub-slot biz-hv-sub-slot--sig" style={{ top: 32, animationDelay: '.6s' }}>
        <span className="biz-hv-dot biz-hv-dot--green" />
        <strong>Activity</strong>
        <em>CF 112</em>
      </div>
      <div className="biz-hv-sub-slot biz-hv-sub-slot--sig" style={{ top: 60, animationDelay: '1.2s' }}>
        <span className="biz-hv-dot biz-hv-dot--violet" />
        <strong>Boundary</strong>
        <em>CF 112</em>
      </div>
      <span className="biz-hv-badge biz-hv-badge--left">
        <i className="live-dot" />
        {t('biz.visuals.signalBadge')}
      </span>
    </div>
  );
}

/**
 * 定时任务监控 hero 动画（概念示意死数据）：
 * 左侧时钟表盘与匀速扫针经时间轴曲线触发右侧 Start / Boundary 双槽，底部徽章独立不遮挡。
 */
export function TimerScheduleVisual() {
  const { t } = useTranslation();
  return (
    <div className="biz-hero-visual biz-hero-visual--tmr" aria-hidden="true">
      <svg viewBox="0 0 360 108">
        <defs>
          <linearGradient id="biz-tmr-grad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#f59e0b" />
            <stop offset="1" stopColor="#3778f6" />
          </linearGradient>
          <path id="biz-tmr-p1" d="M84 44 C132 44 166 22 222 22" />
          <path id="biz-tmr-p2" d="M84 44 C132 44 166 62 222 62" />
        </defs>
        <g className="biz-hv-links">
          <use href="#biz-tmr-p1" />
          <use href="#biz-tmr-p2" />
        </g>
        <g className="biz-hv-flows biz-hv-flows--tmr">
          <use href="#biz-tmr-p1" />
          <use href="#biz-tmr-p2" />
        </g>
        {/* 时钟表盘与匀速扫针 */}
        <circle className="biz-hv-tmr-dial" cx="56" cy="44" r="24" />
        <circle className="biz-hv-tmr-inner" cx="56" cy="44" r="19" />
        <line className="biz-hv-tmr-hand" x1="56" y1="44" x2="56" y2="29" />
        <line className="biz-hv-tmr-hour" x1="56" y1="44" x2="66" y2="44" />
        <circle className="biz-hv-tmr-pivot" cx="56" cy="44" r="2.6" />
        <circle className="biz-hv-particle biz-hv-particle--amber" r="2.8">
          <animateMotion dur="2.1s" repeatCount="indefinite"><mpath href="#biz-tmr-p1" /></animateMotion>
        </circle>
        <circle className="biz-hv-particle" r="2.8">
          <animateMotion dur="2.4s" begin=".7s" repeatCount="indefinite"><mpath href="#biz-tmr-p2" /></animateMotion>
        </circle>
      </svg>
      <div className="biz-hv-route-chip biz-hv-route-chip--tmr" style={{ left: 118, top: 32 }}>
        <ClockCircleOutlined /> cron
      </div>
      <div className="biz-hv-sub-slot biz-hv-sub-slot--tmr" style={{ top: 8, animationDelay: '0s' }}>
        <span className="biz-hv-dot biz-hv-dot--gold" />
        <strong>Start</strong>
        <em>CF 120</em>
      </div>
      <div className="biz-hv-sub-slot biz-hv-sub-slot--tmr" style={{ top: 48, animationDelay: '.9s' }}>
        <span className="biz-hv-dot biz-hv-dot--blue" />
        <strong>Boundary</strong>
        <em>CF 98</em>
      </div>
      <span className="biz-hv-badge biz-hv-badge--left">
        <i className="live-dot" />
        {t('biz.visuals.timerBadge')}
      </span>
    </div>
  );
}
