import { createPinia, setActivePinia } from 'pinia';
import { h } from 'vue';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { mount } from '@vue/test-utils';

const pendingGets = [];
vi.mock('@/api/client', () => ({
  requestGet: vi.fn(() => new Promise((resolve) => pendingGets.push(resolve))),
  requestPost: vi.fn(),
}));

import { requestGet, requestPost } from '@/api/client';
import { useIngestRunsStore } from '@/stores/ingestRuns';
import IngestRunDetailDrawer from '@/views/ingest/IngestRunDetailDrawer.vue';
import IngestView from '@/views/IngestView.vue';

const segmentedStub = {
  props: ['modelValue', 'options'],
  emits: ['update:modelValue'],
  template: '<div class="el-segmented-stub"><button v-for="option in options" :key="option.value" type="button" @click="$emit(\'update:modelValue\', option.value)">{{ option.label }}</button></div>',
};

beforeEach(() => {
  setActivePinia(createPinia());
  pendingGets.splice(0);
  vi.clearAllMocks();
  requestGet.mockImplementation(() => new Promise((resolve) => pendingGets.push(resolve)));
});

describe('ingest run detail drawer', () => {
  it('keeps the main page scrollable while the detail drawer is open', () => {
    const wrapper = mount(IngestRunDetailDrawer, {
      props: { visible: true, runId: 'ingest-a' },
      global: {
        stubs: {
          DetailDrawer: {
            props: { lockScroll: Boolean },
            template: '<div data-testid="detail-drawer" :data-lock-scroll="String(lockScroll)"><slot /></div>',
          },
          'el-button': true,
          'el-descriptions': true,
          'el-descriptions-item': true,
          'el-table-column': true,
          'el-empty': true,
          'el-input': true,
          'el-dialog': true,
        },
      },
    });

    expect(wrapper.get('[data-testid="detail-drawer"]').attributes('data-lock-scroll')).toBe('false');
  });

  it('treats partial failure as retryable but not cancellable and emits explicit failed band ids', async () => {    const wrapper = mount(IngestRunDetailDrawer, {
      props: {
        visible: true,
        runId: 'ingest-a',
        detail: {
          ingest_run_id: 'ingest-a',
          status: 'partial_failure',
          scenes: [
            { scene_id: 'scene-ok', status: 'completed', band_unit_ids: ['band-ok'] },
            { scene_id: 'scene-failed-a', status: 'failed', band_unit_ids: ['band-failed-a'] },
            { scene_id: 'scene-failed-b', status: 'failed', band_unit_ids: ['band-failed-b'] },
          ],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          AppTable: { template: '<div><slot /></div>' },
          StatusTag: { template: '<span />' },
          'el-button': { template: '<button><slot /></button>' },
          'el-input': { template: '<input />' },
          'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { template: '<div><slot /></div>' },
          'el-table-column': { template: '<div />' },
          'el-empty': { template: '<div />' },
          'el-dialog': { template: '<div />' },
        },
      },
    });

    expect(wrapper.text()).toContain('重试全部失败波段');
    expect(wrapper.text()).not.toContain('取消运行');
    await wrapper.findAll('button').find((button) => button.text() === '重试全部失败波段').trigger('click');
    expect(wrapper.emitted('retry-band-units')).toEqual([[['band-failed-a', 'band-failed-b']]]);
  });

  it('labels the source partition batch and shows its readable name above the run id', () => {
    const wrapper = mount(IngestRunDetailDrawer, {
      props: {
        visible: true,
        runId: 'ingest-run-auto-3d142c7a',
        detail: {
          ingest_run_id: 'ingest-run-auto-3d142c7a',
          partition_run_id: 'partition-run-mu4amci4-2s5mss0ogt',
          partition_batch_name: '2021年中国黄土高原GF-1 ARD地表反射率数据-01',
          status: 'completed',
          scenes: [],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          AppTable: { template: '<div><slot /></div>' },
          StatusTag: { template: '<span />' },
          'el-button': { template: '<button><slot /></button>' },
          'el-input': { template: '<input />' },
          'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { props: ['label'], template: '<div><span>{{ label }}</span><slot /></div>' },
          'el-table-column': { template: '<div />' },
          'el-empty': { template: '<div />' },
          'el-dialog': { template: '<div />' },
        },
      },
    });

    expect(wrapper.text()).toContain('剖分批次');
    expect(wrapper.text()).not.toContain('剖分运行');
    expect(wrapper.text()).toContain('2021年中国黄土高原GF-1 ARD地表反射率数据-01');
    expect(wrapper.text()).toContain('partition-run-mu4amci4-2s5mss0ogt');
  });
});

describe('ingest run records table', () => {
  it('shows the partition batch name and keeps the run id traceable', async () => {
    const row = {
      ingest_run_id: 'ingest-run-auto-3d142c7a',
      partition_run_id: 'partition-run-mu4amci4-2s5mss0ogt',
      partition_batch_name: '2021年中国黄土高原GF-1 ARD地表反射率数据-01',
      dataset_code: 'ARD-OPTICAL-f031c14c1623',
      status: 'completed',
      band_count: 1,
      completed_band_count: 1,
      created_at: '2026-09-17T00:12:20+08:00',
    };
    requestGet.mockImplementation((url) => Promise.resolve(url.startsWith('/v1/ingest-runs?')
      ? { items: [row], total: 1, page: 1, page_size: 20 }
      : { items: [], total: 0, page: 1, page_size: 20 }));
    const wrapper = mount(IngestView, {
      global: {
        stubs: {
          AppTable: { template: '<div><slot /></div>' },
          StatusTag: { template: '<span />' },
          IngestRunDetailDrawer: { template: '<div />' },
          'el-segmented': segmentedStub,
          'el-form': { template: '<form><slot /></form>' },
          'el-form-item': { template: '<div><slot /></div>' },
          'el-select': { template: '<div><slot /></div>' },
          'el-option': { template: '<div><slot /></div>' },
          'el-alert': { template: '<div />' },
          'el-progress': { template: '<div />' },
          'el-icon': { template: '<span><slot /></span>' },
          'el-checkbox-group': { template: '<div><slot /></div>' },
          'el-checkbox': { template: '<label><slot /></label>' },
          'el-dialog': { template: '<div><slot /></div>' },
          'el-input': { template: '<input />' },
          'el-pagination': { template: '<div />' },
          'el-button': { template: '<button @click="$emit(\'click\')"><slot /></button>' },
          'el-table-column': {
            props: ['label', 'prop'],
            setup(props, { slots }) {
              const content = () => (slots.default ? slots.default({ row }) : String(row[props.prop] ?? ''));
              return () => h('div', { 'data-label': props.label }, content());
            },
          },
        },
      },
    });

    await vi.waitFor(() => expect(wrapper.text()).toContain('2021年中国黄土高原GF-1 ARD地表反射率数据-01'));
    expect(wrapper.find('[data-label="剖分批次"]').exists()).toBe(true);
    expect(wrapper.find('[data-label="剖分运行"]').exists()).toBe(false);
    expect(wrapper.text()).toContain('ingest-run-auto-3d142c7a');
    expect(wrapper.text()).toContain('partition-run-mu4amci4-2s5mss0ogt');
  });

  it('switches between pending collections and ingest records in one segmented pane control', async () => {
    requestGet.mockImplementation(() => Promise.resolve({ items: [], total: 0, page: 1, page_size: 20 }));
    const wrapper = mount(IngestView, {
      global: {
        stubs: {
          AppTable: { template: '<div><slot /></div>' },
          StatusTag: { template: '<span />' },
          IngestRunDetailDrawer: { template: '<div />' },
          'el-segmented': segmentedStub,
          'el-icon': { template: '<span><slot /></span>' },
          'el-button': { template: '<button @click="$emit(\'click\')"><slot /></button>' },
          'el-form': { template: '<form><slot /></form>' },
          'el-form-item': { template: '<div><slot /></div>' },
          'el-select': { template: '<div><slot /></div>' },
          'el-option': { template: '<div><slot /></div>' },
          'el-checkbox-group': { template: '<div><slot /></div>' },
          'el-checkbox': { template: '<label><slot /></label>' },
          'el-dialog': { template: '<div><slot /><slot name="footer" /></div>' },
          'el-alert': { template: '<div />' },
          'el-progress': { template: '<div />' },
          'el-table-column': { template: '<div />' },
          'el-input': { template: '<input />' },
          'el-pagination': { template: '<div />' },
        },
      },
    });

    await vi.waitFor(() => expect(wrapper.find('[data-testid="ingest-pane-switch"]').exists()).toBe(true));
    expect(wrapper.findAll('.el-segmented-stub button').map((button) => button.text())).toEqual(['待入库集合', '入库记录']);
    expect(wrapper.get('[data-testid="pending-ingest-panel"]').attributes('style') || '').not.toContain('display: none');

    await wrapper.findAll('.el-segmented-stub button').find((button) => button.text() === '入库记录').trigger('click');

    expect(wrapper.get('[data-testid="pending-ingest-panel"]').attributes('style')).toContain('display: none');
    expect(wrapper.get('[data-testid="ingest-history"]').attributes('style') || '').not.toContain('display: none');
  });
});

describe('ingest runs store', () => {
  it('uses the configured search filters and server-side pagination', async () => {
    const store = useIngestRunsStore();
    Object.assign(store.filters, { keyword: 'landsat', datasetId: 'dataset-1', status: 'failed' });
    Object.assign(store.pageState, { page: 2, pageSize: 50 });
    requestGet.mockResolvedValueOnce({
      items: [{ ingest_run_id: 'ingest-2' }],
      total: 101,
      page: 2,
      page_size: 50,
    });

    await store.loadList();

    expect(requestGet).toHaveBeenCalledWith(
      '/v1/ingest-runs?keyword=landsat&dataset_id=dataset-1&status=failed&page=2&page_size=50&sort_by=created_at&sort_order=desc',
      expect.any(Object),
    );
    expect(store.records).toEqual([{ ingest_run_id: 'ingest-2' }]);
    expect(store.pageState.total).toBe(101);
  });

  it('appends the request id when the ingest record list fails with a 500', async () => {
    const store = useIngestRunsStore();
    const error = Object.assign(new Error('入库记录加载失败'), {
      status: 500, code: 'internal_error', requestId: 'walkthrough-req-ingest-500',
    });
    requestGet.mockRejectedValueOnce(error);

    await expect(store.loadList()).rejects.toBe(error);

    expect(store.error).toBe('入库记录加载失败（请求 ID：walkthrough-req-ingest-500）');
  });

  it('uses search filters and server-side pagination for pending collections', async () => {
    const store = useIngestRunsStore();
    Object.assign(store.manualFilters, { keyword: 'partition-run', datasetId: 'dataset-a' });
    Object.assign(store.manualPageState, { page: 2, pageSize: 10 });
    requestGet.mockResolvedValueOnce({
      items: [{ partition_run_id: 'partition-run-2', quality_pass_count: 1, ingested_count: 0 }],
      total: 21,
      page: 2,
      page_size: 10,
    });

    await store.loadManualCandidates();

    expect(requestGet).toHaveBeenCalledWith(
      '/v1/ingest-runs/collections?keyword=partition-run&dataset_id=dataset-a&page=2&page_size=10',
      expect.any(Object),
    );
    expect(store.manualCandidates).toEqual([{ partition_run_id: 'partition-run-2', quality_pass_count: 1, ingested_count: 0 }]);
    expect(store.manualPageState.total).toBe(21);
  });

  it('keeps only the most recently opened run detail', async () => {
    const store = useIngestRunsStore();
    const first = store.openDetail('ingest-a');
    const second = store.openDetail('ingest-b');
    pendingGets[1]({ ingest_run_id: 'ingest-b', dataset_id: 'dataset-b', scenes: [] });
    pendingGets[0]({ ingest_run_id: 'ingest-a', dataset_id: 'dataset-a', scenes: [] });
    await Promise.all([first, second]);
    expect(store.selectedRunId).toBe('ingest-b');
    expect(store.detail.ingest_run_id).toBe('ingest-b');
  });

  it('retries only the explicit failed band ids and refreshes detail and list', async () => {
    const store = useIngestRunsStore();
    requestPost.mockResolvedValue({ status: 'queued' });
    const opened = store.openDetail('ingest-a');
    pendingGets[0]({ ingest_run_id: 'ingest-a', dataset_id: 'dataset-a', scenes: [] });
    await opened;

    const action = store.retryFailedBandUnits(['band-failed']);
    await vi.waitFor(() => expect(pendingGets[1]).toBeTypeOf('function'));
    pendingGets[1]({ ingest_run_id: 'ingest-a', dataset_id: 'dataset-a', scenes: [] });
    await vi.waitFor(() => expect(pendingGets[2]).toBeTypeOf('function'));
    pendingGets[2]({ items: [], total: 0, page: 1, page_size: 20 });
    await action;

    expect(requestPost).toHaveBeenCalledWith('/v1/ingest-runs/ingest-a/retry', { band_unit_ids: ['band-failed'] });
  });

  it('cancels an ingest run independently from its partition and load batch ids', async () => {
    const store = useIngestRunsStore();
    requestPost.mockResolvedValue({ status: 'cancelled' });
    const opened = store.openDetail('ingest-a');
    pendingGets[0]({ ingest_run_id: 'ingest-a', partition_run_id: 'partition-a', scenes: [] });
    await opened;

    const action = store.cancelRun('operator request');
    await vi.waitFor(() => expect(pendingGets[1]).toBeTypeOf('function'));
    pendingGets[1]({ ingest_run_id: 'ingest-a', partition_run_id: 'partition-a', scenes: [] });
    await vi.waitFor(() => expect(pendingGets[2]).toBeTypeOf('function'));
    pendingGets[2]({ items: [], total: 0, page: 1, page_size: 20 });
    await action;

    expect(requestPost).toHaveBeenCalledWith('/v1/ingest-runs/ingest-a/cancel', { reason: 'operator request' });
  });
});

describe('manual ingest selection', () => {
  it('shows selectable data as dataset, scene, and readable band hierarchy', async () => {
    const collection = {
      partition_run_id: 'partition-run-a', dataset_count: 1, scene_count: 1, quality_pass_count: 2, ingested_count: 0, grid_configs: [{ grid_type: 'geohash', grid_level: 4 }],
      units: [
        { dataset_id: 'dataset-a', dataset_code: 'ARD-OPTICAL', dataset_title: '光学遥感样例', data_type: 'optical', scene_id: 'scene-internal', scene_key: 'LC08_120029_20240622', band_unit_id: 'band-internal-a', band_code: 'B04', band_name: '红光', band_type: 'spectral', display_order: 1, grid_type: 'geohash', grid_level: 4, quality_status: 'pass', ingest_status: 'pending' },
        { dataset_id: 'dataset-a', dataset_code: 'ARD-OPTICAL', dataset_title: '光学遥感样例', data_type: 'optical', scene_id: 'scene-internal', scene_key: 'LC08_120029_20240622', band_unit_id: 'band-internal-b', band_code: 'B08', band_name: '近红外', band_type: 'spectral', display_order: 2, grid_type: 'geohash', grid_level: 4, quality_status: 'warn', ingest_status: 'pending' },
      ],
    };
    const multiCollection = {
      partition_run_id: 'partition-run-b', dataset_count: 2, scene_count: 2, quality_pass_count: 4, ingested_count: 0,
      datasets: [
        { dataset_id: 'dataset-b', dataset_code: 'ARD-RADAR', dataset_title: '雷达遥感样例' },
        { dataset_id: 'dataset-c', dataset_code: 'ARD-PRODUCT', dataset_title: '信息产品样例' },
      ],
      units: [],
    };
    requestGet.mockImplementation((url) => Promise.resolve(url.startsWith('/v1/ingest-runs?')
      ? { items: [], total: 0, page: 1, page_size: 20 }
      : { items: [collection, multiCollection] }));
    const wrapper = mount(IngestView, {
      global: {
        stubs: {
          AppTable: { template: '<div><slot /></div>' },
          StatusTag: { template: '<span />' },
          IngestRunDetailDrawer: { template: '<div />' },
          'el-segmented': segmentedStub,
          'el-icon': { template: '<span><slot /></span>' },
          'el-button': { template: '<button @click="$emit(\'click\')"><slot /></button>' },
          'el-form': { template: '<form><slot /></form>' },
          'el-form-item': { template: '<div><slot /></div>' },
          'el-select': { template: '<div><slot /></div>' },
          'el-option': { template: '<div><slot /></div>' },
          'el-checkbox-group': { template: '<div><slot /></div>' },
          'el-checkbox': { template: '<label><slot /></label>' },
          'el-dialog': { template: '<div><slot /><slot name="footer" /></div>' },
          'el-alert': { template: '<div />' },
          'el-progress': { template: '<div />' },
          'el-table-column': { template: '<div />' },
          'el-input': { template: '<input />' },
          'el-pagination': { template: '<div />' },
        },
      },
    });

    await vi.waitFor(() => expect(wrapper.findAll('button').some((button) => button.text() === '选择数据入库')).toBe(true));
    const pendingRows = wrapper.findAll('.pending-ingest-row');
    expect(pendingRows).toHaveLength(2);
    expect(pendingRows[0].text()).toContain('光学遥感样例');
    expect(pendingRows[0].text()).toContain('partition-run-a');
    expect(pendingRows[1].text()).toContain('雷达遥感样例 等 2 个数据集');
    const candidateRequestCount = () => requestGet.mock.calls.filter(([url]) => url.startsWith('/v1/ingest-runs/collections?')).length;
    const initialCandidateRequests = candidateRequestCount();
    await wrapper.findAll('button').find((button) => button.text() === '刷新').trigger('click');
    await vi.waitFor(() => expect(candidateRequestCount()).toBeGreaterThan(initialCandidateRequests));
    await wrapper.findAll('button').find((button) => button.text() === '选择数据入库').trigger('click');
    await vi.waitFor(() => expect(wrapper.get('[data-testid="manual-ingest-tree"]')).toBeTruthy());

    expect(wrapper.text()).toContain('光学遥感样例');
    expect(wrapper.text()).toContain('经纬度格网 · 层级 4');
    expect(wrapper.text()).toContain('LC08_120029_20240622');
    expect(wrapper.text()).toContain('B04 · 红光');
    expect(wrapper.text()).toContain('B08 · 近红外');
    expect(wrapper.findAll('.manual-select-all')).toHaveLength(2);
    expect(wrapper.text()).toContain('全选数据集');
    expect(wrapper.text()).toContain('全选该景');
    expect(wrapper.text()).not.toContain('band-internal-a');
    expect(wrapper.text()).not.toContain('scene-internal');
  });
});
