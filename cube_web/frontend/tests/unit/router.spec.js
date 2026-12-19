import { createMemoryHistory, createRouter } from 'vue-router';
import { describe, expect, it, vi } from 'vitest';

import router, { installGuards, safeLocalTarget } from '@/router';
import { navItems } from '@/data/navigation';

describe('router guards', () => {
  it('exposes only the unified data management route', () => {
    expect(router.hasRoute('data-management')).toBe(true);
    expect(router.hasRoute('datasets')).toBe(false);
  });

  it('shows only modules granted to a data operator', () => {
    const labels = navItems({
      isSuperAdmin: false,
      can: (permission) => ['data_import:view', 'data_import:operate'].includes(permission),
    }).map((item) => item.label);

    expect(labels).not.toContain('资源调度');
    expect(labels).not.toContain('后台管理');
    expect(labels).not.toContain('系统配置');
    expect(labels).toContain('ARD数据载入');
    expect(labels).toContain('分析就绪数据剖分');
    expect(labels).toContain('剖分数据服务');
    expect(labels).toContain('全球离散格网模型与编码');
  });

  it('hides the system configuration entry even for a configured operator', () => {
    const items = navItems({
      isSuperAdmin: false,
      can: (permission) => permission === 'system_config:view',
    });

    // 页面与路由保留，只是导航不再展示「系统配置」。
    expect(items.map((item) => item.label)).toEqual(['首页', '后台管理']);
    expect(items.find((item) => item.label === '系统配置')).toBeUndefined();
  });

  it('sends an unauthenticated protected route to the auth redirect with its local target', async () => {
    const redirectToAuth = vi.fn();
    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/data-management', component: { template: '<div />' }, meta: { requiresAuth: true } }],
    });
    installGuards(router, {
      ready: () => true,
      authenticated: () => false,
      admin: () => false,
      redirectToAuth,
    });

    await router.push('/data-management?status=completed');

    expect(redirectToAuth).toHaveBeenCalledWith('/data-management?status=completed');
  });

  it('waits for auth bootstrap and preserves query and hash in a single redirect', async () => {
    let releaseReady;
    const ready = new Promise((resolve) => { releaseReady = resolve; });
    const redirectToAuth = vi.fn();
    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/data-management', component: { template: '<div />' }, meta: { requiresAuth: true } }],
    });
    installGuards(router, {
      ready: () => ready,
      authenticated: () => false,
      admin: () => false,
      redirectToAuth,
    });

    const navigation = router.push('/data-management?status=completed#dataset-row-3');
    await Promise.resolve();
    expect(redirectToAuth).not.toHaveBeenCalled();

    releaseReady();
    await navigation;

    expect(redirectToAuth).toHaveBeenCalledTimes(1);
    expect(redirectToAuth).toHaveBeenCalledWith('/data-management?status=completed#dataset-row-3');
  });

  it('redirects a non-admin away from the partitioning route', async () => {
    const router = createRouter({
      history: createMemoryHistory(),
      routes: [
        { path: '/partition', component: { template: '<div />' }, meta: { requiresAuth: true, requiresAdmin: true } },
        { path: '/encoding', name: 'encoding', component: { template: '<div />' } },
      ],
    });
    installGuards(router, {
      ready: () => true,
      authenticated: () => true,
      admin: () => false,
      redirectToAuth: vi.fn(),
    });

    await router.push('/partition');

    expect(router.currentRoute.value.fullPath).toBe('/encoding');
  });

  it('redirects an authenticated user without a page permission', async () => {
    const router = createRouter({
      history: createMemoryHistory(),
      routes: [
        { path: '/config', component: { template: '<div />' }, meta: { requiresAuth: true, permission: 'system_config:view' } },
        { path: '/encoding', name: 'encoding', component: { template: '<div />' } },
      ],
    });
    installGuards(router, {
      ready: () => true,
      authenticated: () => true,
      admin: () => false,
      can: () => false,
      redirectToAuth: vi.fn(),
    });

    await router.push('/config');

    expect(router.currentRoute.value.fullPath).toBe('/encoding');
  });

  it('only accepts a same-origin local callback target', () => {
    expect(safeLocalTarget('/data-management?status=completed')).toBe('/data-management?status=completed');
    expect(safeLocalTarget('/config#quality-report')).toBe('/config#quality-report');
    expect(safeLocalTarget('/partition?module=optical&load_batch_id=batch-1#map')).toBe('/partition?module=optical&load_batch_id=batch-1#map');
    expect(safeLocalTarget('//portal.example')).toBe('');
    expect(safeLocalTarget('/\\portal.example')).toBe('');
    expect(safeLocalTarget('/\t/portal.example')).toBe('');
    expect(safeLocalTarget('/%2f%2fportal.example')).toBe('');
    expect(safeLocalTarget('/%5cportal.example')).toBe('');
    expect(safeLocalTarget('/data/%2e%2e//portal.example')).toBe('');
    expect(safeLocalTarget('https://portal.example')).toBe('');
    expect(safeLocalTarget('javascript:alert(1)')).toBe('');
    expect(safeLocalTarget('')).toBe('');
  });
});
