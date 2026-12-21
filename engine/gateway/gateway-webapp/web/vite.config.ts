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
import type { ServerResponse } from 'node:http';
import { defineConfig } from 'vite';
import type { Plugin } from 'vite';
import react from '@vitejs/plugin-react';

// 产物直接落模块 static/webapp（进程内静态挂载 /webapp/**）；hash 路由无服务端 fallback 需要
/** 构建产物协议头：全部 js chunk 与 css 产物头部注入 AGPL 版权声明（index.html 的头随源文件保留） */
function licenseHeaderPlugin(): Plugin {
  return {
    name: 'license-header',
    generateBundle(_, bundle) {
      for (const file of Object.values(bundle)) {
        if (file.type === 'chunk' && file.fileName.endsWith('.js')) {
          file.code = LICENSE_BANNER + '\n' + file.code;
        } else if (file.type === 'asset' && file.fileName.endsWith('.css')) {
          file.source = LICENSE_BANNER + '\n' + String(file.source);
        }
      }
    },
  };
}
const LICENSE_BANNER = `/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */`;

/** 调度中心大集群模拟（DISPATCH_MOCK=1 启用，仅 dev server，不动页面源码）：40 节点 × 120 分区 × 3 副本的
 *  扩容半程态——验证节点列表溢出内滚/右轨长内容。mock 分支 res.end() 后必须 return，
 *  否则请求落到 proxy/404 处理会二次写响应打挂 dev server（技能既有教训） */
function dispatchMockPlugin(): Plugin {
  const member = (i: number) => `node${String(i).padStart(2, '00')}`;
  const buildMeta = (partitions: number, nodeCount: number) => {
    const rows = [];
    for (let p = 1; p <= partitions; p++) {
      const replicas = [0, 13, 27].map((offset, idx) => ({
        memberId: member(((p - 1 + offset * 7) % nodeCount) + 1),
        priority: 3 - idx,
      }));
      rows.push({
        partitionGroup: 'raft-partition',
        partitionId: p,
        targetPriority: 3,
        primaryMemberId: replicas[0].memberId,
        partitionMembers: replicas,
      });
    }
    return rows;
  };
  const dispatchVo = () => {
    const target = buildMeta(120, 40);
    const current = buildMeta(90, 30);
    const landing = target.flatMap((p) =>
      [...p.partitionMembers].sort((a, b) => b.priority - a.priority).map((m) => ({ pid: p.partitionId, member: m.memberId })),
    );
    const now = Date.now();
    const executions = landing.map((slot, i) => ({
      dispatchPlanExecutionId: 1000 + i,
      executionOrder: i,
      state: i < 150 ? 'SUCCEED' : i === 150 ? 'EXECUTED' : 'WAIT',
      memberId: slot.member,
      message: '',
      startTime: now - (360 - i) * 3000,
      endTime: i < 150 ? now - (360 - i) * 2900 : -1,
      dueDate: -1,
      remaining: i < 150 ? -1 : 360 - i,
      planType: 'DISTRIBUTE_PARALLEL',
      executionType: slot.pid <= 90 ? 'BOOTSTRAP' : 'JOIN',
      partitionId: slot.pid,
    }));
    return {
      business: {
        clusterMeta: {
          version: 9,
          replicationFactor: 3,
          currentReplicationFactor: 3,
          currentPartitionCount: 90,
          createTime: now - 86400000,
          updateTime: now - 60000,
          meta: current,
          lastMeta: current.slice(0, 60),
        },
        dispatchPlan: {
          dispatchPlanId: 2251799813685446,
          dispatchPlanType: 'DISTRIBUTE_PARALLEL',
          dispatchState: 'EXECUTING',
          applyPlan: true,
          initialize: false,
          oldPartitionsCount: 90,
          expectPartitionsCount: 120,
          oldReplicationFactor: 3,
          expectReplicationFactor: 3,
          executionPlan: executions,
          meta: target,
          oldMeta: current,
          transferSourceId: [],
        },
      },
      admin: {
        clusterMeta: {
          version: 4,
          replicationFactor: 1,
          currentReplicationFactor: 1,
          currentPartitionCount: 1,
          createTime: now - 86400000,
          updateTime: now - 60000,
          meta: {
            partitionGroup: 'admin-partition',
            partitionId: 1,
            targetPriority: 1,
            primaryMemberId: member(1),
            partitionMembers: [{ memberId: member(1), priority: 1 }],
          },
          lastMeta: {
            partitionGroup: 'admin-partition',
            partitionId: 1,
            targetPriority: 1,
            primaryMemberId: member(1),
            partitionMembers: [{ memberId: member(1), priority: 1 }],
          },
        },
        dispatchPlan: null,
      },
    };
  };
  return {
    name: 'dispatch-mock',
    configureServer(server) {
      server.middlewares.use((req, res, next) => {
        if (req.url === '/api/v1/webapp/dispatch') {
          res.setHeader('Content-Type', 'application/json');
          res.end(JSON.stringify({ code: 0, success: true, message: 'ok', data: dispatchVo(), timestamp: Date.now() }));
          return;
        }
        if (req.url === '/api/v1/webapp/dispatch/events') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
          const timer = setInterval(() => res.write(': ping\n\n'), 15000);
          res.on('close', () => clearInterval(timer));
          return;
        }
        next();
      });
    },
  };
}

/**
 * 前端全壳预览 mock（WEBAPP_MOCK=1 启用，仅 dev server）：无引擎依赖地预览整个控制台——
 * 登录会话、单节点两分区集群拓扑、worker/网关空表、SSE 心跳、监控空快照、业务查询空分页。
 * dispatch 页复用 dispatchMockPlugin 的数据。不启用时走真实代理（server.proxy）。
 * 陷阱：mock 分支 res.end() 后必须 return，否则二次写响应打挂 dev server。
 */
function webappMockPlugin(): Plugin {
  const envelope = (data: unknown) => ({ code: 0, success: true, message: 'ok', data, timestamp: Date.now() });
  const me = { username: 'admin', roles: ['admin'] };
  const broker = {
    memberId: 'node01',
    address: '127.0.0.1:26502',
    nodeSourceId: 1,
    state: 'ONLINE',
    partitions: [1, 2].map((id) => ({
      group: 'raft-partition',
      id,
      role: 'LEADER',
      health: 'HEALTHY',
      term: 1,
      shardId: id,
      proxiedShardIds: [],
    })),
  };
  const sseHeartbeat = (res: ServerResponse) => {
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
    const timer = setInterval(() => res.write(': ping\n\n'), 15000);
    res.on('close', () => clearInterval(timer));
  };
  return {
    name: 'webapp-mock',
    configureServer(server) {
      server.middlewares.use((req, res, next) => {
        const path = new URL(req.url ?? '/', 'http://localhost').pathname;
        if (!path.startsWith('/api/v1/webapp')) {
          next();
          return;
        }
        const json = (data: unknown) => {
          res.setHeader('Content-Type', 'application/json');
          res.end(JSON.stringify(envelope(data)));
        };
        if (req.method === 'POST' && path === '/api/v1/webapp/login') {
          json(me);
          return;
        }
        if (req.method === 'POST' && path === '/api/v1/webapp/logout') {
          json(null);
          return;
        }
        if (req.method === 'GET' && path === '/api/v1/webapp/me') {
          json(me);
          return;
        }
        if (req.method === 'GET' && path === '/api/v1/webapp/cluster/events') {
          sseHeartbeat(res);
          return;
        }
        if (req.method === 'GET' && path === '/api/v1/webapp/gateways/load/stream') {
          sseHeartbeat(res);
          return;
        }
        if (req.method === 'GET' && path === '/api/v1/webapp/cluster/brokers') {
          json([broker]);
          return;
        }
        if (req.method === 'GET' && path === '/api/v1/webapp/cluster/workers') {
          json([]);
          return;
        }
        if (req.method === 'GET' && path === '/api/v1/webapp/gateways') {
          json([{ nodeId: 'node01', version: 'mock-dev', grpcAddress: '127.0.0.1:26500', allowClientDiscovery: true }]);
          return;
        }
        if (req.method === 'GET' && path === '/api/v1/webapp/monitoring') {
          json({ nodeId: 'node01', sampledAt: Date.now(), windowSize: 1800, summary: [], series: [] });
          return;
        }
        if (req.method === 'GET' && path.startsWith('/api/v1/webapp/business/')) {
          // 游标分页查询统一空页；单查（/business/xxx/{id}）返回 null，详情页自身有空态
          json(path.match(/\/business\/[^/]+\/[^/]+\/?$/) && !path.includes('?') ? null : { rows: [], nextCursor: null });
          return;
        }
        json(null);
      });
    },
  };
}

export default defineConfig({
  base: '/webapp/',
  plugins: [
    react(),
    licenseHeaderPlugin(),
    // WEBAPP_MOCK 全壳预览时 dispatch 页也一并 mock（webappMockPlugin 兜其余端点）
    ...((process.env.DISPATCH_MOCK || process.env.WEBAPP_MOCK) === '1' ? [dispatchMockPlugin()] : []),
    ...(process.env.WEBAPP_MOCK === '1' ? [webappMockPlugin()] : []),
  ],
  build: {
    outDir: '../src/main/resources/static/webapp',
    emptyOutDir: true,
    sourcemap: false,
  },
  server: {
    port: 5177,
    proxy: {
      '/api': {
        // 本地联调可用 WEBAPP_API_TARGET 指到其他 broker 实例（默认 2024 用户本地端口）
        target: process.env.WEBAPP_API_TARGET ?? 'http://127.0.0.1:2024',
        changeOrigin: true,
      },
    },
  },
});
