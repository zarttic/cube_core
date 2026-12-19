import { flushPromises, mount } from '@vue/test-utils';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const { confirmMock, routeLeaveGuards } = vi.hoisted(() => ({
  confirmMock: vi.fn(),
  routeLeaveGuards: [],
}));

vi.mock('vue-router', () => ({
  onBeforeRouteLeave: (guard) => {
    routeLeaveGuards.push(guard);
  },
}));

vi.mock('element-plus', () => ({
  ElMessage: { success: vi.fn(), error: vi.fn() },
  ElMessageBox: { confirm: confirmMock },
}));

vi.mock('@/api/client', () => ({
  apiPrefixes: () => ({ configPrefix: '/v1/config' }),
  requestJson: vi.fn(),
}));

vi.mock('@/utils/errorHandler', () => ({
  notifyApiError: vi.fn(),
}));

import { requestJson } from '@/api/client';
import ConfigView from '@/views/ConfigView.vue';

const wrappers = [];

const stubs = {
  'el-button': {
    props: ['loading', 'icon', 'type'],
    emits: ['click'],
    template: '<button type="button" @click="$emit(\'click\')"><slot /></button>',
  },
  'el-tabs': { template: '<div><slot /></div>' },
  'el-tab-pane': { props: ['label'], template: '<section><slot /></section>' },
  'el-form': { template: '<form><slot /></form>' },
  'el-form-item': { props: ['label'], template: '<div class="form-item" :data-label="label"><slot /></div>' },
  'el-select': {
    props: ['modelValue'],
    emits: ['update:modelValue'],
    template: '<div class="select-stub" :data-value="modelValue"><input class="select-input" :value="modelValue" @input="$emit(\'update:modelValue\', $event.target.value)" /><slot /></div>',
  },
  'el-option': { props: ['label', 'value'], template: '<span />' },
  'el-input': {
    props: ['modelValue'],
    emits: ['update:modelValue'],
    template: '<input :value="modelValue" />',
  },
  'el-input-number': {
    props: ['modelValue'],
    emits: ['update:modelValue'],
    template: '<input type="number" :value="modelValue" />',
  },
  'el-switch': {
    props: ['modelValue'],
    emits: ['update:modelValue'],
    template: '<input type="checkbox" :checked="modelValue" />',
  },
};

function response(overrides = {}) {
  return {
    config: {
      partition: {
        optical: {
          grid_type: 'geohash',
          grid_level: 5,
          partition_backend: 'ray',
        },
      },
      quality: {
        optical: {
          target_crs: 'EPSG:4326',
          history_limit: 20,
        },
      },
      ...overrides,
    },
    runtime: {},
    updated_at: '',
  };
}

async function mountConfig(initial = response()) {
  requestJson.mockResolvedValueOnce(initial);
  const wrapper = mount(ConfigView, {
    global: {
      stubs,
      directives: { loading: () => {} },
    },
  });
  wrappers.push(wrapper);
  await flushPromises();
  return wrapper;
}

function qualityCrsSelect(wrapper) {
  return wrapper.get('[data-label="光学质检目标 CRS"] .select-stub');
}

async function setQualityCrs(wrapper, value) {
  await qualityCrsSelect(wrapper).get('input').setValue(value);
}

function actionButton(wrapper, label) {
  const button = wrapper.findAll('button').find((item) => item.text() === label);
  if (!button) throw new Error(`button not found: ${label}`);
  return button;
}

beforeEach(() => {
  routeLeaveGuards.length = 0;
  requestJson.mockReset();
  confirmMock.mockReset();
});

afterEach(() => {
  wrappers.splice(0).forEach((wrapper) => wrapper.unmount());
  vi.clearAllMocks();
});

describe('ConfigView', () => {
  it('shows the grid boundary CRS and saves editable quality CRS without partition target_crs', async () => {
    const wrapper = await mountConfig();

    expect(wrapper.get('[data-label="格网边界坐标系"]').text()).toContain('EPSG:4326');
    expect(wrapper.find('[data-label="目标 CRS"]').exists()).toBe(false);

    await setQualityCrs(wrapper, 'EPSG:32648');
    const saved = response({
      quality: { optical: { target_crs: 'EPSG:32648', history_limit: 20 } },
    });
    requestJson.mockResolvedValueOnce(saved);

    await actionButton(wrapper, '保存配置').trigger('click');
    await flushPromises();

    const savedPayload = requestJson.mock.calls.at(-1)[1].config;
    expect(requestJson).toHaveBeenLastCalledWith('/v1/config/update', { config: savedPayload });
    expect(savedPayload.partition.optical.target_crs).toBeUndefined();
    expect(savedPayload.quality.optical.target_crs).toBe('EPSG:32648');
    expect(qualityCrsSelect(wrapper).attributes('data-value')).toBe('EPSG:32648');
  });

  it('strips a returned legacy partition target_crs before saving', async () => {
    const wrapper = await mountConfig(response({
      partition: {
        optical: {
          grid_type: 'geohash',
          grid_level: 5,
          target_crs: 'EPSG:32648',
        },
      },
    }));

    requestJson.mockResolvedValueOnce(response());
    await actionButton(wrapper, '保存配置').trigger('click');
    await flushPromises();

    const payload = requestJson.mock.calls.at(-1)[1].config;
    expect(payload.partition.optical.target_crs).toBeUndefined();
    expect(payload.quality.optical.target_crs).toBe('EPSG:4326');
  });

  it('asks before leaving with unsaved changes and stays when cancelled', async () => {
    const wrapper = await mountConfig();
    const guard = routeLeaveGuards.at(-1);

    await expect(guard()).resolves.toBe(true);
    expect(confirmMock).not.toHaveBeenCalled();

    await setQualityCrs(wrapper, 'EPSG:32648');
    confirmMock.mockRejectedValueOnce('cancel');

    await expect(guard()).resolves.toBe(false);
    expect(confirmMock).toHaveBeenCalledWith('有未保存的修改，离开后修改会丢失。', '未保存的修改', {
      confirmButtonText: '离开',
      cancelButtonText: '留在此页',
      type: 'warning',
    });

    confirmMock.mockResolvedValueOnce('confirm');
    await expect(guard()).resolves.toBe(true);
  });

  it('asks before reloading unsaved changes and keeps them when cancelled', async () => {
    const wrapper = await mountConfig();
    await setQualityCrs(wrapper, 'EPSG:32648');
    confirmMock.mockRejectedValueOnce('cancel');

    await actionButton(wrapper, '重新加载').trigger('click');
    await flushPromises();

    expect(confirmMock).toHaveBeenCalledWith('有未保存的修改，重新加载后修改会丢失。', '重新加载', {
      confirmButtonText: '重新加载',
      cancelButtonText: '留在此页',
      type: 'warning',
    });
    expect(requestJson).toHaveBeenCalledTimes(1);

    requestJson.mockResolvedValueOnce(response());
    confirmMock.mockResolvedValueOnce('confirm');
    await actionButton(wrapper, '重新加载').trigger('click');
    await flushPromises();

    expect(requestJson).toHaveBeenLastCalledWith('/v1/config/get', {});
  });

  it('clears the dirty state and beforeunload guard after saving', async () => {
    const wrapper = await mountConfig();
    await setQualityCrs(wrapper, 'EPSG:32648');

    const dirtyUnload = new Event('beforeunload', { cancelable: true });
    window.dispatchEvent(dirtyUnload);
    expect(dirtyUnload.defaultPrevented).toBe(true);

    requestJson.mockResolvedValueOnce(response({
      quality: { optical: { target_crs: 'EPSG:32648', history_limit: 20 } },
    }));
    await actionButton(wrapper, '保存配置').trigger('click');
    await flushPromises();

    const cleanUnload = new Event('beforeunload', { cancelable: true });
    window.dispatchEvent(cleanUnload);
    expect(cleanUnload.defaultPrevented).toBe(false);
    await expect(routeLeaveGuards.at(-1)()).resolves.toBe(true);

    wrapper.unmount();
    wrappers.pop();
    const unmountedUnload = new Event('beforeunload', { cancelable: true });
    window.dispatchEvent(unmountedUnload);
    expect(unmountedUnload.defaultPrevented).toBe(false);
  });
});
