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
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { ReactNode } from 'react';
import { AutoComplete, Avatar, Badge, Button, Drawer, Dropdown, Input, Layout, Menu } from 'antd';
import type { InputRef, MenuProps } from 'antd';
import { useTranslation } from 'react-i18next';
import {
  ApartmentOutlined,
  ApiOutlined,
  AppstoreOutlined,
  AuditOutlined,
  BellOutlined,
  CheckCircleFilled,
  ClockCircleOutlined,
  ClusterOutlined,
  ControlOutlined,
  DashboardOutlined,
  DeploymentUnitOutlined,
  DownOutlined,
  GatewayOutlined,
  LineChartOutlined,
  LogoutOutlined,
  MailOutlined,
  MenuFoldOutlined,
  MenuOutlined,
  MenuUnfoldOutlined,
  NodeIndexOutlined,
  PartitionOutlined,
  SearchOutlined,
  SoundOutlined,
  ThunderboltOutlined,
  WarningFilled,
} from '@ant-design/icons';
import { Outlet, useLocation, useNavigate } from 'react-router-dom';
import ClusterBrand from '../components/ClusterBrand';
import { LanguageToggle, ThemeToggle } from '../components/PreferenceSwitchers';
import { useBrokers } from '../data/ClusterDataContext';
import { logout } from '../api';
import type { MeInfo } from '../api';
import { getPartitionCells } from '../utils/cluster';

const { Header, Sider, Content } = Layout;

/** 菜单路由表：label 走 i18n（语言切换即时生效），subtitle 维持英文副标（现状设计） */
const ROUTES: { path: string; labelKey: string; subtitle: string }[] = [
  { path: '/', labelKey: 'app.menu.monitoring', subtitle: 'Live cluster metrics' },
  { path: '/overview', labelKey: 'app.menu.dashboard', subtitle: 'Cluster overview' },
  { path: '/nodes', labelKey: 'app.menu.nodes', subtitle: 'Broker nodes' },
  { path: '/partitions', labelKey: 'app.menu.partitions', subtitle: 'Business raft partitions' },
  { path: '/admin-partitions', labelKey: 'app.menu.adminPartitions', subtitle: 'Admin partitions' },
  { path: '/dispatch-graph', labelKey: 'app.menu.dispatch', subtitle: 'Dispatch graph & replica landing' },
  { path: '/gateways', labelKey: 'app.menu.gateways', subtitle: 'Gateway discovery & load' },
  { path: '/workers', labelKey: 'app.menu.workers', subtitle: 'Job orchestration' },
  { path: '/definitions', labelKey: 'app.menu.definitions', subtitle: 'Process definitions & BPMN preview' },
  { path: '/templates', labelKey: 'app.menu.templates', subtitle: 'Global template resources' },
  { path: '/instances', labelKey: 'app.menu.instances', subtitle: 'Process instances & history archive' },
  { path: '/user-tasks', labelKey: 'app.menu.userTasks', subtitle: 'Active user tasks per partition' },
  { path: '/jobs', labelKey: 'app.menu.jobs', subtitle: 'Active jobs per partition' },
  { path: '/message-subscriptions', labelKey: 'app.menu.messageSubscriptions', subtitle: 'Message start & activity subscriptions' },
  { path: '/signal-subscriptions', labelKey: 'app.menu.signalSubscriptions', subtitle: 'Signal start & activity subscriptions' },
  { path: '/timers', labelKey: 'app.menu.timers', subtitle: 'Start event & activity timers' },
];

const MENU_ICONS: Record<string, ReactNode> = {
  '/': <LineChartOutlined />,
  '/overview': <DashboardOutlined />,
  '/nodes': <ClusterOutlined />,
  '/partitions': <PartitionOutlined />,
  '/admin-partitions': <ControlOutlined />,
  '/dispatch-graph': <NodeIndexOutlined />,
  '/gateways': <GatewayOutlined />,
  '/workers': <ApiOutlined />,
  '/definitions': <ApartmentOutlined />,
  '/templates': <AppstoreOutlined />,
  '/instances': <DeploymentUnitOutlined />,
  '/user-tasks': <AuditOutlined />,
  '/jobs': <ThunderboltOutlined />,
  '/message-subscriptions': <MailOutlined />,
  '/signal-subscriptions': <SoundOutlined />,
  '/timers': <ClockCircleOutlined />,
};

/** 侧栏分组（默认全部展开；侧栏折叠时由 AntD 自动切换为分组图标悬浮子菜单） */
const MENU_GROUPS: { key: string; labelKey: string; icon: ReactNode; paths: string[] }[] = [
  { key: 'group-overview', labelKey: 'app.menu.groupOverview', icon: <DashboardOutlined />, paths: ['/', '/overview'] },
  { key: 'group-cluster', labelKey: 'app.menu.groupCluster', icon: <ClusterOutlined />, paths: ['/nodes', '/partitions', '/admin-partitions', '/dispatch-graph', '/gateways', '/workers'] },
  { key: 'group-business', labelKey: 'app.menu.groupBusiness', icon: <DeploymentUnitOutlined />, paths: ['/definitions', '/templates', '/instances', '/user-tasks', '/jobs', '/message-subscriptions', '/signal-subscriptions', '/timers'] },
];

export default function AdminLayout({ user, onLoggedOut }: { user: MeInfo; onLoggedOut: () => void }) {
  const { t } = useTranslation();
  // 侧栏宽度动画与菜单模式切换解耦：mode 切换（inline ↔ 图标）的重挂/动画重放瞬态一旦
  // 落在宽度过渡中就会以"文字堆积"呈现——折叠时先收窄、收完再切图标模式；展开时先切回
  // inline（窄宽度下瞬时挂载、被裁切不可见），随后再播宽度展开。动画全程只有宽度在动
  const [siderCollapsed, setSiderCollapsed] = useState(false);
  const [menuCollapsed, setMenuCollapsed] = useState(false);
  const modeTimer = useRef<number | undefined>(undefined);
  const toggleCollapsed = useCallback(() => {
    window.clearTimeout(modeTimer.current);
    if (!siderCollapsed) {
      setSiderCollapsed(true);
      modeTimer.current = window.setTimeout(() => setMenuCollapsed(true), 260);
    } else {
      setMenuCollapsed(false);
      modeTimer.current = window.setTimeout(() => setSiderCollapsed(false), 30);
    }
  }, [siderCollapsed]);
  const [openKeys, setOpenKeys] = useState<string[]>(MENU_GROUPS.map((group) => group.key));
  const indicatorRef = useRef<HTMLSpanElement>(null);
  const menuWrapRef = useRef<HTMLDivElement>(null);
  const [mobileOpen, setMobileOpen] = useState(false);
  const [search, setSearch] = useState('');
  const inputRef = useRef<InputRef>(null);
  const location = useLocation();
  const navigate = useNavigate();
  const brokers = useBrokers();
  const partitions = useMemo(() => getPartitionCells(brokers), [brokers]);
  const logicalPartitions = new Set(partitions.map((item) => `${item.group}-${item.id}`)).size;
  const unhealthy = partitions.filter((item) => item.health !== 'HEALTHY');

  // 独立详情页（/instances/:id、/templates/:id）归属各自的列表菜单
  const activeMenuPath = /^\/(instances|templates)\/[^/]+$/.test(location.pathname)
    ? location.pathname.slice(0, location.pathname.lastIndexOf('/'))
    : location.pathname;

  const currentRoute = useMemo(() => {
    if (location.pathname.startsWith('/instances/')) {
      return {
        title: t('biz.bpm.detailPageTitle'),
        subtitle: 'Process instance diagram, activities & variables',
      };
    }
    if (location.pathname.startsWith('/templates/')) {
      return {
        title: t('biz.template.previewPageTitle'),
        subtitle: 'Template JSON, element & properties',
      };
    }
    const route = ROUTES.find((item) => item.path === location.pathname) ?? ROUTES[0];
    return { title: t(route.labelKey), subtitle: route.subtitle };
  }, [location.pathname, t]);

  const menuItems = useMemo<NonNullable<MenuProps['items']>>(() => MENU_GROUPS.map((group) => ({
    key: group.key,
    icon: group.icon,
    label: t(group.labelKey),
    children: group.paths.map((path) => {
      const route = ROUTES.find((item) => item.path === path)!;
      return { key: route.path, icon: MENU_ICONS[route.path], label: t(route.labelKey) };
    }),
  })), [t]);

  /** 滑动选中指示器：把指示层对齐到当前选中项（选中切换、分组展开收起后重测）。
   *  top 存内容坐标（滚动容器 = wrap 自身，指示器随内容滚），滚动菜单不需要也不会改变对齐 */
  const alignIndicator = useCallback(() => {
    const indicator = indicatorRef.current;
    const wrap = menuWrapRef.current;
    if (!indicator || !wrap) return;
    const active = wrap.querySelector<HTMLElement>('.navigation-menu .ant-menu-item-selected');
    if (!active) {
      indicator.classList.remove('nav-indicator--ready');
      return;
    }
    const wrapRect = wrap.getBoundingClientRect();
    const rect = active.getBoundingClientRect();
    indicator.style.left = `${rect.left - wrapRect.left}px`;
    indicator.style.width = `${rect.width}px`;
    indicator.style.top = `${rect.top - wrapRect.top + wrap.scrollTop}px`;
    indicator.style.height = `${active.offsetHeight}px`;
    indicator.classList.add('nav-indicator--ready');
  }, []);

  // 选中切换/分组展开收起/语言切换后对齐；子菜单高度动画 ~0.2s，结束后复测一次终态位置
  useEffect(() => {
    if (menuCollapsed) return;
    alignIndicator();
    const raf = requestAnimationFrame(alignIndicator);
    const timer = window.setTimeout(alignIndicator, 260);
    return () => {
      cancelAnimationFrame(raf);
      window.clearTimeout(timer);
    };
  }, [activeMenuPath, menuCollapsed, openKeys, t, alignIndicator]);

  /** 手风琴 stagger 只在用户点分组标题展开时播一次；折叠/恢复重挂不播（重挂重播是堆叠感来源） */
  const [navStagger, setNavStagger] = useState(false);
  const staggerTimer = useRef<number | undefined>(undefined);
  const handleOpenChange: MenuProps['onOpenChange'] = (keys) => {
    if (menuCollapsed) return;
    setOpenKeys(keys as string[]);
    const opened = MENU_GROUPS.some(
      (group) => !openKeys.includes(group.key) && keys.includes(group.key),
    );
    if (!opened) return;
    setNavStagger(true);
    window.clearTimeout(staggerTimer.current);
    staggerTimer.current = window.setTimeout(() => setNavStagger(false), 420);
  };

  /** 页面搜索选项：label 用当前语言，导航查表随语言重建 */
  const searchRoutes = useMemo(() => Object.fromEntries(ROUTES.map((route) => [t(route.labelKey), route.path])), [t]);
  const pageSuffix = t('app.common.pageSuffix');

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
        event.preventDefault();
        inputRef.current?.focus();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, []);

  useEffect(() => setMobileOpen(false), [location.pathname]);

  const searchOptions = useMemo(() => [
    ...ROUTES.map((route) => {
      const label = t(route.labelKey);
      return { value: label, label: `${label} · ${pageSuffix}` };
    }),
    ...brokers.map((broker) => ({ value: broker.memberId, label: `${broker.memberId} · ${broker.address}` })),
  ], [brokers, t, pageSuffix]);

  const navigateFromMenu: MenuProps['onClick'] = ({ key }) => navigate(key);
  const navigation = (
    <div
      className={[
        'nav-menu-wrap',
        navStagger ? 'nav-menu-wrap--stagger' : '',
      ].filter(Boolean).join(' ')}
      ref={menuWrapRef}
    >
      {!siderCollapsed && <span className="nav-indicator" ref={indicatorRef} aria-hidden="true" />}
      <Menu
        mode="inline"
        items={menuItems}
        openKeys={menuCollapsed ? undefined : openKeys}
        onOpenChange={handleOpenChange}
        triggerSubMenuAction="click"
        selectedKeys={[activeMenuPath]}
        onClick={navigateFromMenu}
        inlineCollapsed={menuCollapsed}
        // 关闭 antd 的 collapse 高度动画：它会把子菜单压到 height:0 再撑开，过渡中子项极易在
        // 宽度/模式切换时溢出堆叠；子菜单直接全高就位，点击展开由 nav-sub-item-in 子项渐显呈现
        motion={{ motionName: '' }}
        className="navigation-menu"
      />
    </div>
  );

  const clusterCard = (
    <div className="sider-cluster-card">
      <div className="mini-topology" aria-hidden="true">
        <span className="mini-topology__line" />
        <i /><i /><i />
      </div>
      <strong>Orcheng Cluster</strong>
      <span><i className="live-dot" /> {unhealthy.length ? t('app.sider.replicasAttention', { count: unhealthy.length }) : t('app.sider.allHealthy')}</span>
      <small>{t('app.sider.stats', { nodes: brokers.length, partitions: logicalPartitions })}</small>
    </div>
  );

  const doLogout = async () => {
    try {
      await logout();
    } finally {
      onLoggedOut();
      /* 2026-12-03 用户要求：重登后回到退出前页面——当前路径（含查询串）放进 state，由 LoginPage 的 from 机制接住 */
      navigate('/login', { replace: true, state: { from: location.pathname + location.search } });
    }
  };

  return (
    <Layout className="app-shell">
      <Sider
        className="desktop-sider"
        theme="light"
        width={236}
        collapsedWidth={82}
        collapsed={siderCollapsed}
        trigger={null}
      >
        <div className="sider-inner">
          <ClusterBrand compact={siderCollapsed} />
          {navigation}
          <div className="sider-bottom">
            {!siderCollapsed && clusterCard}
            <button className="collapse-button" onClick={toggleCollapsed} aria-label={siderCollapsed ? t('app.menu.expandNav') : t('app.menu.collapseNav')}>
              {siderCollapsed ? <MenuUnfoldOutlined /> : <MenuFoldOutlined />}
              {!siderCollapsed && <span>{t('app.menu.collapseNav')}</span>}
            </button>
          </div>
        </div>
      </Sider>

      <Drawer
        className="mobile-navigation"
        placement="left"
        size={278}
        open={mobileOpen}
        onClose={() => setMobileOpen(false)}
        closable={false}
        styles={{ body: { padding: 0 } }}
      >
        <div className="mobile-navigation__inner">
          <ClusterBrand />
          {navigation}
          {clusterCard}
        </div>
      </Drawer>

      <Layout className="main-layout">
        <Header className="app-header">
          <div className="app-header__title">
            <Button className="mobile-menu-button" type="text" icon={<MenuOutlined />} onClick={() => setMobileOpen(true)} aria-label={t('app.menu.openNav')} />
            <div>
              <strong>{currentRoute.title}</strong>
              <span>{currentRoute.subtitle}</span>
            </div>
          </div>
          <div className="app-header__actions">
            <AutoComplete
              className="global-search"
              value={search}
              options={searchOptions}
              onChange={setSearch}
              filterOption={(input, option) => String(option?.label ?? '').toLowerCase().includes(input.toLowerCase())}
              onSelect={(value) => {
                navigate(searchRoutes[value] ?? `/nodes?keyword=${encodeURIComponent(value)}`);
                setSearch('');
              }}
            >
              <Input ref={inputRef} prefix={<SearchOutlined />} suffix={<kbd>⌘ K</kbd>} placeholder={t('app.header.searchPlaceholder')} variant="filled" aria-label={t('app.header.searchAria')} />
            </AutoComplete>
            <div className="header-cluster-status"><i className="live-dot" /><span>{t('app.header.cluster')}</span><b>{unhealthy.length ? t('app.header.attention') : t('app.header.running')}</b></div>
            <Dropdown
              trigger={['click']}
              placement="bottomRight"
              dropdownRender={() => (
                <div className="notification-popover">
                  <div className="notification-popover__header"><strong>{t('app.header.notificationCenter')}</strong><span>{unhealthy.length ? t('app.header.unreadCount', { count: unhealthy.length }) : t('app.header.noUnread')}</span></div>
                  {unhealthy.length === 0 && (
                    <div className="notification-item"><span className="notification-item__icon success"><CheckCircleFilled /></span><div><strong>{t('app.header.clusterHealthy')}</strong><p>{t('app.header.allPartitionsHealthy')}</p><small>{t('app.header.justNow')}</small></div></div>
                  )}
                  {unhealthy.slice(0, 4).map((item) => (
                    <div className="notification-item" key={`${item.group}-${item.id}-${item.broker.memberId}`}>
                      <span className="notification-item__icon warning"><WarningFilled /></span>
                      <div><strong>{t('app.header.partitionHealthTitle')}</strong><p>{t('app.header.partitionHealthBody', { member: item.broker.memberId, partition: `${item.group}-${item.id}` })}</p><small>{t('app.header.seeMatrix')}</small></div>
                    </div>
                  ))}
                  <button onClick={() => navigate('/partitions')}>{t('app.header.viewClusterStatus')} <span>→</span></button>
                </div>
              )}
            >
              <Badge count={unhealthy.length} size="small" offset={[-3, 4]}><Button className="header-icon-button" type="text" icon={<BellOutlined />} aria-label={t('app.header.notifications')} /></Badge>
            </Dropdown>
            <ThemeToggle />
            <LanguageToggle />
            <span className="header-divider" />
            <Dropdown menu={{ items: [
              { key: 'logout', icon: <LogoutOutlined />, label: t('app.header.logout') },
            ], onClick: ({ key }) => {
              if (key === 'logout') {
                void doLogout();
              }
            } }} placement="bottomRight">
              <button className="admin-profile"><Avatar size={36} className="admin-avatar">{user.username.charAt(0).toUpperCase()}</Avatar><span><strong>{user.username}</strong><small>{user.roles[0] ?? t('app.header.fallbackRole')}</small></span><DownOutlined /></button>
            </Dropdown>
          </div>
        </Header>
        <Content className="app-content">
          <div className="route-frame" key={location.pathname}><Outlet /></div>
        </Content>
        {/* 2026-12-03 footer 移出 app-content（flex:1 拉伸容器）：margin-top:auto 在拉伸容器里与视口缩放形成
            连续解空间（壳高钉旧值不回收、出现整页多余滚动条）；在 main-layout（高度仅由 min-height 决定）里贴底确定 */}
        <footer className="app-footer">
          <span>ORCHENG CLUSTER CONSOLE</span>
          {user.filingInfo && <span>{user.filingInfo}</span>}
          <span>{t('app.footer.tagline')}</span>
        </footer>
      </Layout>
    </Layout>
  );
}
