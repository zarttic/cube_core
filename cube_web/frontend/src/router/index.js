import { createRouter, createWebHistory } from 'vue-router';

import { authRequired } from '@/config';
import { portalHomeUrl } from '@/data/navigation';
import { useSubUserStore } from '@/stores/subUser';

const viewModules = import.meta.glob('../views/*.vue');

function view(name) {
  return viewModules[`../views/${name}.vue`];
}

let resolveApplicationAuth;
const applicationAuthReady = new Promise((resolve) => {
  resolveApplicationAuth = resolve;
});

export function resolveApplicationAuthReady() {
  resolveApplicationAuth();
}

const UNSAFE_TARGET_CHARS = /[\u0000-\u001f\u007f\\]/;

export function safeLocalTarget(value) {
  const target = String(value || '');
  if (!target.startsWith('/') || target.startsWith('//')) return '';
  if (UNSAFE_TARGET_CHARS.test(target)) return '';
  try {
    const resolved = new URL(target, 'http://local.invalid');
    if (resolved.origin !== 'http://local.invalid' || resolved.pathname.startsWith('//')) return '';
  } catch {
    return '';
  }
  const rawPath = target.split(/[?#]/, 1)[0];
  let decodedPath;
  try {
    decodedPath = decodeURIComponent(rawPath);
  } catch {
    return '';
  }
  if (!decodedPath.startsWith('/') || decodedPath.startsWith('//') || UNSAFE_TARGET_CHARS.test(decodedPath)) return '';
  return target;
}

export function installGuards(routerInstance, dependencies) {
  const {
    ready,
    authenticated,
    admin,
    can = admin,
    redirectToAuth,
  } = dependencies;

  routerInstance.beforeEach(async (to) => {
    await ready();
    if (to.meta.requiresAuth && !authenticated()) {
      redirectToAuth(safeLocalTarget(to.fullPath) || '/');
      return false;
    }
    if (to.meta.permission && !can(to.meta.permission)) return { name: 'encoding' };
    if (to.meta.requiresAdmin && !admin()) return { name: 'encoding' };
    return true;
  });
}

const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/partition', name: 'partition', component: view('PartitionView'), meta: { requiresAuth: true, permission: 'data_import:view' } },
    { path: '/data-management', name: 'data-management', component: view('DataManagementView'), meta: { requiresAuth: true, permission: 'data_import:view' } },
    { path: '/quality', name: 'quality', component: view('QualityView'), meta: { requiresAuth: true, permission: 'data_import:view' } },
    { path: '/encoding', name: 'encoding', component: view('EncodingView'), meta: { requiresAuth: true } },
    { path: '/config', name: 'config', component: view('ConfigView'), meta: { requiresAuth: true, permission: 'system_config:view' } },
    { path: '/callback', name: 'callback', component: view('PartitionView') },
    { path: '/', redirect: '/partition' },
    { path: '/:pathMatch(.*)*', redirect: '/partition' },
  ],
});

installGuards(router, {
  ready: () => applicationAuthReady,
  authenticated: () => !authRequired() || useSubUserStore().isAuthenticated.value,
  admin: () => !authRequired() || useSubUserStore().isAdmin.value,
  can: (permission) => !authRequired() || useSubUserStore().can(permission),
  redirectToAuth: (target) => useSubUserStore().redirectToAuth(target),
  portalHomeUrl,
});

export default router;
