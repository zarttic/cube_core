<script setup>
import { onMounted, ref } from 'vue';
import { ElMessage } from 'element-plus';

import { onAuthFailure } from '@/api/authEvents';
import { loadAuthRuntimeConfig } from '@/config';
import AppLayout from '@/layouts/AppLayout.vue';
import router, { resolveApplicationAuthReady, safeLocalTarget } from '@/router';
import { useSubUserStore } from '@/stores/subUser';

const authReady = ref(false);
const authError = ref('');
const retryTarget = ref('');
const userStore = useSubUserStore();

function targetFromState(stateValue) {
  if (!stateValue) return '';
  try {
    const decoded = JSON.parse(decodeURIComponent(window.atob(stateValue)));
    return safeLocalTarget(decoded?.target);
  } catch {
    return '';
  }
}

async function initializeApplicationAuth() {
  let callbackTarget = '';
  try {
    await loadAuthRuntimeConfig();
    const params = new URLSearchParams(window.location.search);
    const isCallback = window.location.pathname === '/callback' && Boolean(params.get('code'));
    if (isCallback) {
      const state = params.get('state') || '';
      const requestedTarget = targetFromState(state) || safeLocalTarget(params.get('target'));
      if (requestedTarget) retryTarget.value = requestedTarget;
      await userStore.exchangeCode(params.get('code'), state);
      callbackTarget = requestedTarget || '/partition';
    } else if (localStorage.getItem('access_token')) {
      try {
        await userStore.fetchUserInfo();
      } catch {
        userStore.persistToken('');
        userStore.persistUserInfo({});
      }
    }
  } catch (error) {
    userStore.persistToken('');
    userStore.persistUserInfo({});
    authError.value = '登录回调处理失败，请重新登录。';
    console.error('Authentication callback failed', error);
  }
  // 必须先放行路由守卫，由守卫按 to.fullPath 统一执行一次未登录跳转。
  resolveApplicationAuthReady();
  if (callbackTarget) {
    try {
      await router.isReady();
      await router.replace(callbackTarget);
    } catch (error) {
      console.error('Authentication callback redirect failed', error);
    }
  }
  authReady.value = true;
}

function retryLogin() {
  authError.value = '';
  userStore.redirectToAuth(retryTarget.value || '/');
}

onMounted(() => {
  onAuthFailure(() => {
    if (userStore.handleSessionExpired()) {
      ElMessage.warning('登录已过期，请重新登录');
    }
  });
  initializeApplicationAuth();
});
</script>

<template>
  <AppLayout>
    <div v-if="authError" class="auth-error" role="alert">
      <p>{{ authError }}</p>
      <el-button type="primary" @click="retryLogin">重新登录</el-button>
    </div>
    <RouterView v-else-if="authReady" />
  </AppLayout>
</template>

<style scoped>
.auth-error {
  padding: 32px;
  text-align: center;
}

.auth-error p {
  margin: 0 0 16px;
}
</style>
