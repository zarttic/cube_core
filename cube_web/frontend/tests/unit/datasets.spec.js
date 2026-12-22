import { createPinia, setActivePinia } from 'pinia';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { flushPromises, mount } from '@vue/test-utils';

const deferred = [];
vi.mock('@/api/client', () => ({
  requestGet: vi.fn(() => new Promise((resolve) => deferred.push(resolve))),
  requestJson: vi.fn(),
  requestPost: vi.fn(),
}));

import { requestGet, requestJson } from '@/api/client';
import { useDatasetsStore } from '@/stores/datasets';
import DatasetDetailDrawer from '@/views/datasets/DatasetDetailDrawer.vue';

const wrappers = [];
afterEach(() => {
  wrappers.splice(0).forEach((wrapper) => wrapper.unmount());
  deferred.splice(0);
  vi.clearAllMocks();
});

describe('datasets store', () => {
  it('keeps only the most recently opened dataset detail', async () => {
    setActivePinia(createPinia());
    const store = useDatasetsStore();
    const first = store.openDetail('dataset-a');
    const second = store.openDetail('dataset-b');
    deferred[1]({ dataset_id: 'dataset-b', dataset_title: 'B' });
    await Promise.resolve();
    deferred[2]({ hidden_roles: [] });
    deferred[0]({ dataset_id: 'dataset-a', dataset_title: 'A' });
    await Promise.all([first, second]);
    expect(store.selectedDatasetId).toBe('dataset-b');
    expect(store.detail.overview.dataset_title).toBe('B');
  });

  it('uses scene-level dataset filters without a load-batch ownership filter', async () => {
    setActivePinia(createPinia());
    const store = useDatasetsStore();
    store.filters.dataType = 'optical';
    store.filters.timeStart = '2026-01-01';
    store.filters.timeEnd = '2026-06-30';
    const pending = store.loadList();
    deferred.at(-1)({ items: [], total: 0, page: 1, page_size: 20 });
    await pending;
    const { requestGet } = await import('@/api/client');
    expect(requestGet.mock.calls.at(-1)[0]).toContain('data_type=optical');
    expect(requestGet.mock.calls.at(-1)[0]).toContain('time_start=2026-01-01');
    expect(requestGet.mock.calls.at(-1)[0]).toContain('time_end=2026-06-30');
    expect(requestGet.mock.calls.at(-1)[0]).toContain('/v1/datasets?');
    expect(requestGet.mock.calls.at(-1)[0]).not.toContain('batch_id');
    expect(requestGet.mock.calls.at(-1)[0]).not.toContain('datasetIds');
  });

  it('deletes the selected dataset and resets detail identity before refreshing the list', async () => {
    setActivePinia(createPinia());
    const store = useDatasetsStore();
    store.selectedDatasetId = 'dataset-a';
    store.detailVisible = true;
    // 服务端已改为异步删除：202 返回任务 id，行与对象由后台 worker 删除。
    requestJson.mockResolvedValue({
      deletion_id: 'del-1', dataset_id: 'dataset-a', dataset_title: 'A', status: 'queued',
    });
    requestGet.mockResolvedValueOnce({ items: [], total: 0, page: 1, page_size: 20 });

    const response = await store.deleteDataset();

    expect(requestJson).toHaveBeenCalledWith('/v1/datasets/dataset-a', {}, { method: 'DELETE' });
    expect(response.deletion_id).toBe('del-1');
    expect(store.selectedDatasetId).toBe('');
    expect(store.detailVisible).toBe(false);
    expect(store.pendingDeletions['del-1'].status).toBe('queued');
  });

  it('hides a dataset from the list while its deletion is queued', async () => {
    setActivePinia(createPinia());
    const store = useDatasetsStore();
    store.selectedDatasetId = 'dataset-a';
    requestJson.mockResolvedValue({
      deletion_id: 'del-1', dataset_id: 'dataset-a', dataset_title: 'A', status: 'queued',
    });
    requestGet.mockResolvedValueOnce({
      items: [{ dataset_id: 'dataset-a' }, { dataset_id: 'dataset-b' }],
      total: 2, page: 1, page_size: 20,
    });

    await store.deleteDataset();

    expect(store.records.map((row) => row.dataset_id)).toEqual(['dataset-b']);
  });

  it('polls the deletion job and clears the pending state once it succeeds', async () => {
    vi.useFakeTimers();
    try {
      setActivePinia(createPinia());
      const store = useDatasetsStore();
      store.selectedDatasetId = 'dataset-a';
      requestJson.mockResolvedValue({
        deletion_id: 'del-1', dataset_id: 'dataset-a', dataset_title: 'A', status: 'queued',
      });
      requestGet
        .mockResolvedValueOnce({ items: [], total: 0, page: 1, page_size: 20 })  // 提交后的列表刷新
        .mockResolvedValueOnce({                                                      // 第一次轮询
          deletion_id: 'del-1', dataset_id: 'dataset-a', status: 'running',
          progress: { deleted_total: 120, last_step: 'partition.indexes' },
        })
        .mockResolvedValueOnce({ deletion_id: 'del-1', dataset_id: 'dataset-a', status: 'succeeded' })
        .mockResolvedValueOnce({ items: [], total: 0, page: 1, page_size: 20 });  // 完成后的列表刷新

      await store.deleteDataset();
      // 首轮轮询立即发出（不等定时器），随后按 2s 间隔继续。
      await vi.advanceTimersByTimeAsync(0);
      expect(store.pendingDeletions['del-1'].status).toBe('running');
      expect(store.activeDeletions[0].progress.deleted_total).toBe(120);

      await vi.advanceTimersByTimeAsync(2100);
      expect(store.pendingDeletions['del-1']).toBeUndefined();
      expect(requestGet.mock.calls.map((call) => call[0])).toContain('/v1/datasets/deletions/del-1');
    } finally {
      vi.useRealTimers();
    }
  });

  it('surfaces a failed deletion job and keeps the dataset listed', async () => {
    vi.useFakeTimers();
    try {
      setActivePinia(createPinia());
      const store = useDatasetsStore();
      store.selectedDatasetId = 'dataset-a';
      requestJson.mockResolvedValue({
        deletion_id: 'del-2', dataset_id: 'dataset-a', dataset_title: 'A', status: 'queued',
      });
      requestGet
        .mockResolvedValueOnce({ items: [{ dataset_id: 'dataset-a' }], total: 1, page: 1, page_size: 20 })
        .mockResolvedValueOnce({
          deletion_id: 'del-2', dataset_id: 'dataset-a', status: 'failed',
          error_message: 'MinIO 不可用',
        })
        .mockResolvedValueOnce({ items: [{ dataset_id: 'dataset-a' }], total: 1, page: 1, page_size: 20 });

      await store.deleteDataset();
      await vi.advanceTimersByTimeAsync(0);

      expect(store.pendingDeletions['del-2']).toBeUndefined();
      expect(store.error).toContain('MinIO');
      expect(store.records.map((row) => row.dataset_id)).toEqual(['dataset-a']);
    } finally {
      vi.useRealTimers();
    }
  });
});

describe('DatasetDetailDrawer', () => {
  it('locks the selected grid when queuing a dataset repartition', async () => {
    const wrapper = mount(DatasetDetailDrawer, {
      props: {
        visible: true, datasetId: 'dataset-1', activeTab: 'scenes',
        detail: {
          overview: { dataset_id: 'dataset-1', dataset_code: 'dataset-1', data_type: 'optical' },
          scenes: { items: [{
            scene_id: 'scene-1', bands: [{ band_unit_id: 'band-1', band_code: 'B04', grid_statuses: [] }],
          }] },
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' }, StatusTag: { template: '<span />' }, AppTable: { template: '<div />' },
          'el-tabs': { template: '<div><slot /></div>' }, 'el-tab-pane': { template: '<section><slot /></section>' },
          'el-button': { template: '<button><slot /></button>' }, 'el-tooltip': { template: '<span><slot /></span>' },
          'el-dialog': { template: '<div><slot /></div>' }, 'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { template: '<div><slot /></div>' }, 'el-table-column': { template: '<div />' },
        },
      },
    });
    wrappers.push(wrapper);

    wrapper.vm.repartitionGridType = 'mgrs';
    wrapper.vm.repartitionGridLevel = 0;
    wrapper.vm.selectedPartitionBandIds = ['band-1'];
    wrapper.vm.draftName = '平面格网重剖分';
    wrapper.vm.queuePartition();

    expect(wrapper.emitted('queue-partition')[0][0]).toMatchObject({
      grid_config_locked: true,
      partition: { grid_type: 'mgrs', requested_grid_level: 0, partition_method: 'logical' },
    });
  });

  it('locks the carbon dataset repartition grid to the hexagon grid', async () => {
    const wrapper = mount(DatasetDetailDrawer, {
      props: {
        visible: true, datasetId: 'dataset-carbon', activeTab: 'scenes',
        detail: {
          overview: { dataset_id: 'dataset-carbon', dataset_code: 'dataset-carbon', data_type: 'carbon' },
          scenes: { items: [{
            scene_id: 'scene-1', bands: [{ band_unit_id: 'band-1', band_code: 'xco2', grid_statuses: [] }],
          }] },
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' }, StatusTag: { template: '<span />' }, AppTable: { template: '<div />' },
          'el-tabs': { template: '<div><slot /></div>' }, 'el-tab-pane': { template: '<section><slot /></section>' },
          'el-button': { template: '<button><slot /></button>' }, 'el-tooltip': { template: '<span><slot /></span>' },
          'el-dialog': { template: '<div><slot /></div>' }, 'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { template: '<div><slot /></div>' }, 'el-table-column': { template: '<div />' },
          'el-select': { props: ['disabled'], template: '<select :disabled="disabled"><slot /></select>' },
          'el-option': { template: '<option><slot /></option>' },
        },
      },
    });
    wrappers.push(wrapper);

    expect(wrapper.vm.repartitionGridLocked).toBe(true);
    expect(wrapper.vm.repartitionGridType).toBe('isea4h');
    expect(wrapper.vm.repartitionGridOptions.map((grid) => grid.value)).toEqual(['isea4h']);
    const gridSelect = wrapper.get('[data-testid="repartition-grid-type"]');
    expect(gridSelect.attributes('disabled')).toBeDefined();
    expect(gridSelect.findAll('option')).toHaveLength(1);

    wrapper.vm.changeRepartitionGrid('geohash');
    expect(wrapper.vm.repartitionGridType).toBe('isea4h');

    wrapper.vm.selectedPartitionBandIds = ['band-1'];
    wrapper.vm.draftName = '碳卫星重剖分';
    wrapper.vm.queuePartition();
    expect(wrapper.emitted('queue-partition')[0][0]).toMatchObject({
      grid_config_locked: true,
      partition: { grid_type: 'isea4h', partition_method: 'entity' },
    });
  });

  it('keeps every grid option for a non-carbon dataset', async () => {
    const wrapper = mount(DatasetDetailDrawer, {
      props: {
        visible: true, datasetId: 'dataset-1', activeTab: 'scenes',
        detail: {
          overview: { dataset_id: 'dataset-1', dataset_code: 'dataset-1', data_type: 'optical' },
          scenes: { items: [{ scene_id: 'scene-1', bands: [{ band_unit_id: 'band-1', band_code: 'B04', grid_statuses: [] }] }] },
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' }, StatusTag: { template: '<span />' }, AppTable: { template: '<div />' },
          'el-tabs': { template: '<div><slot /></div>' }, 'el-tab-pane': { template: '<section><slot /></section>' },
          'el-button': { template: '<button><slot /></button>' }, 'el-tooltip': { template: '<span><slot /></span>' },
          'el-dialog': { template: '<div><slot /></div>' }, 'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { template: '<div><slot /></div>' }, 'el-table-column': { template: '<div />' },
          'el-select': { props: ['disabled'], template: '<select :disabled="disabled"><slot /></select>' },
          'el-option': { template: '<option><slot /></option>' },
        },
      },
    });
    wrappers.push(wrapper);

    expect(wrapper.vm.repartitionGridLocked).toBe(false);
    expect(wrapper.vm.repartitionGridOptions.map((grid) => grid.value)).toEqual(['geohash', 'mgrs', 'isea4h']);
    expect(wrapper.get('[data-testid="repartition-grid-type"]').attributes('disabled')).toBeUndefined();
  });

  it('groups band units below their scene in the dataset detail', async () => {
    const wrapper = mount(DatasetDetailDrawer, {
      props: {
        visible: true, datasetId: 'dataset-1', activeTab: 'scenes',
        detail: {
          overview: {
            dataset_id: 'dataset-1', data_type: 'optical',
            grid_summary: {
              geohash: { partition: 0, quality: 0, ingest: 0, total: 1 },
              mgrs: { partition: 1, quality: 1, ingest: 1, total: 1 },
              isea4h: { partition: 0, quality: 0, ingest: 0, total: 1 },
            },
          },
          scenes: { items: [{
            scene_id: 'scene-1', scene_key: '景一', status: 'available',
            acquisition_time: '2026-07-18T00:00:00+08:00',
            bands: [{
              band_unit_id: 'band-1', asset_id: 'asset-1', band_code: 'B04',
              band_name: '红光', band_type: 'spectral', unit: 'reflectance',
              grid_statuses: [{
                grid_type: 'mgrs', grid_level: 1, partition_status: 'completed',
                quality_status: 'pass', ingest_status: 'completed',
              }],
            }],
          }] },
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { template: '<span />' },
          AppTable: { template: '<div />' },
          'el-tabs': { template: '<div><slot /></div>' },
          'el-tab-pane': { template: '<section><slot name="label" /><slot /></section>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tooltip': { template: '<span><slot /></span>' },
          'el-form': { template: '<form><slot /></form>' },
          'el-form-item': { template: '<div><slot /></div>' },
          'el-input': { template: '<input />' },
          'el-dialog': { template: '<div />' },
          'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { template: '<div><slot /></div>' },
          'el-empty': { template: '<div />' },
          'el-pagination': { template: '<div />' },
          'el-table-column': { template: '<div />' },
        },
      },
    });
    wrappers.push(wrapper);

    expect(wrapper.get('[data-testid="managed-scene-scene-1"]').text()).toContain('景一');
    await wrapper.get('[data-testid="managed-scene-scene-1"] .scene-toggle').trigger('click');
    expect(wrapper.get('[data-testid="managed-band-band-1"]').text()).toContain('B04 · 红光 [reflectance]');
    expect(wrapper.get('[data-testid="managed-band-band-1"]').text()).toContain('band-1');
    expect(wrapper.get('[data-testid="dataset-grid-summary-geohash"]').text()).toContain('剖分 0/1');
    expect(wrapper.get('[data-testid="dataset-grid-summary-geohash"]').text()).toContain('质检 0/1');
    expect(wrapper.get('[data-testid="dataset-grid-summary-geohash"]').text()).toContain('入库 0/1');
    expect(wrapper.get('[data-testid="dataset-grid-summary-mgrs"]').text()).toContain('质检 1/1');
    expect(wrapper.findAll('.grid-summary-row')).toHaveLength(3);
    expect(wrapper.find('[data-testid="dataset-grid-preview"]').exists()).toBe(false);
    const gridTags = wrapper.findAll('.band-grid-status');
    expect(gridTags.find((tag) => tag.text().includes('经纬度格网')).classes()).toContain('is-empty');
    expect(gridTags.find((tag) => tag.text().includes('平面格网')).classes()).toContain('is-ingested');
    expect(wrapper.get('[data-testid="delete-grid-band-1-mgrs"]').text()).toBe('删除');
    expect(wrapper.find('.band-workflow').exists()).toBe(false);

    await wrapper.setProps({ pendingGridDeletes: { 'dataset-1::band-1::mgrs': { taskId: 'task-delete-1' } } });
    expect(wrapper.findAll('.band-grid-status').find((tag) => tag.text().includes('平面格网')).text()).toContain('删除中');
  });

  it('renders scene, ingest and provenance alongside the existing detail tabs', () => {
    const wrapper = mount(DatasetDetailDrawer, {
      props: { visible: true, datasetId: 'dataset-1', detail: {} },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          AppTable: { template: '<div><slot /></div>' },
          'el-tabs': { template: '<div><slot /></div>' },
          'el-tab-pane': { template: '<section><slot name="label" /><slot /></section>' },
          'el-table-column': { props: ['label'], template: '<div>{{ label }}<slot :row="{}" /></div>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tooltip': { template: '<span><slot /></span>' },
          'el-form': { template: '<form><slot /></form>' },
          'el-form-item': { template: '<div><slot /></div>' },
          'el-input': { template: '<input />' },
          'el-dialog': { template: '<div><slot /><slot name="footer" /></div>' },
          'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { template: '<div><slot /></div>' },
          'el-empty': { template: '<div />' },
          'el-pagination': { template: '<div />' },
        },
      },
    });
    wrappers.push(wrapper);
    expect(wrapper.text()).toContain('概览');
    expect(wrapper.text()).toContain('数据');
    expect(wrapper.text()).not.toContain('资产');
    expect(wrapper.text()).toContain('数据');
    expect(wrapper.text()).toContain('剖分记录');
    expect(wrapper.text()).toContain('瓦片');
    expect(wrapper.text()).toContain('格网位置');
    expect(wrapper.text()).toContain('瓦片文件');
    expect(wrapper.text()).toContain('入库内容');
    expect(wrapper.text()).not.toContain('索引');
    expect(wrapper.text()).toContain('经纬度格网');
    expect(wrapper.text()).toContain('质检');
    expect(wrapper.text()).not.toContain('发布');
    expect(wrapper.text()).toContain('入库记录');
    expect(wrapper.text()).toContain('来源追踪');
    expect(wrapper.text()).not.toContain('重新质检');

    wrapper.vm.openQualityRecord('quality-a');
    expect(wrapper.vm.linkedQualityRunId).toBe('quality-a');
    expect(wrapper.emitted('tab-change')).toContainEqual(['quality']);
  });

  it('does not expose manual ingest in the data-management detail', async () => {
    const wrapper = mount(DatasetDetailDrawer, {
      props: {
        visible: true,
        datasetId: 'dataset-ready',
        detail: {
          overview: {
            dataset_id: 'dataset-ready', current_output_version: 'v1',
            quality_status: 'pass', ingest_status: 'pending',
          },
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          AppTable: { template: '<div><slot /></div>' },
          StatusTag: { template: '<span />' },
          'el-tabs': { template: '<div><slot /></div>' },
          'el-tab-pane': { template: '<section><slot name="label" /><slot /></section>' },
          'el-table-column': { template: '<div />' },
          'el-button': { props: ['disabled'], template: '<button :disabled="disabled"><slot /></button>' },
          'el-checkbox': { props: ['modelValue', 'label'], template: '<span />' },
          'el-tooltip': { template: '<span><slot /></span>' },
          'el-form': { template: '<form><slot /></form>' },
          'el-form-item': { template: '<div><slot /></div>' },
          'el-input': { template: '<input />' },
          'el-dialog': { template: '<div />' },
          'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { template: '<div><slot /></div>' },
          'el-empty': { template: '<div />' },
          'el-pagination': { template: '<div />' },
        },
      },
    });
    wrappers.push(wrapper);

    expect(wrapper.text()).not.toContain('手动入库');

    await wrapper.setProps({
      detail: {
        overview: {
          dataset_id: 'dataset-ready', current_output_version: 'v1',
            quality_status: 'fail', ingest_status: 'pending',
        },
      },
    });
    expect(wrapper.text()).not.toContain('手动入库');
  });

  it('exposes dataset-level cascade deletion from the overview', () => {
    const wrapper = mount(DatasetDetailDrawer, {
      props: {
        visible: true,
        datasetId: 'dataset-a',
        detail: { overview: { dataset_id: 'dataset-a', dataset_title: '数据集 A' } },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          AppTable: { template: '<div><slot /></div>' },
          'el-tabs': { template: '<div><slot /></div>' },
          'el-tab-pane': { template: '<section><slot name="label" /><slot /></section>' },
          'el-table-column': { template: '<div />' },
          StatusTag: { template: '<span />' },
          'el-tooltip': { template: '<span><slot /></span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-descriptions': { template: '<div><slot /></div>' },
          'el-descriptions-item': { template: '<div><slot /></div>' },
          'el-empty': { template: '<div />' },
        },
      },
    });
    wrappers.push(wrapper);

    expect(wrapper.get('[data-testid="delete-dataset"]').text()).toContain('删除数据集');
  });
});

describe('dataset metadata editing', () => {
  it('shows the request ID when the dataset list fails with a 500', async () => {
    setActivePinia(createPinia());
    const store = useDatasetsStore();
    const error = Object.assign(new Error('服务器内部错误，请稍后重试'), {
      status: 500, requestId: 'req-list-500',
    });
    requestGet.mockRejectedValueOnce(error);

    await expect(store.loadList()).rejects.toBe(error);

    expect(store.error).toBe('服务器内部错误，请稍后重试（请求 ID：req-list-500）');
  });

  it('sends the loaded timestamp and refreshes the overview after a metadata save', async () => {
    setActivePinia(createPinia());
    const store = useDatasetsStore();
    store.selectedDatasetId = 'dataset-a';
    store.detailVisible = true;
    store.detail.overview = {
      dataset_id: 'dataset-a', dataset_title: '旧标题', updated_at: '2026-07-15T00:00:00.000000+00:00',
    };
    requestJson.mockResolvedValueOnce({
      dataset_id: 'dataset-a', dataset_title: '新标题', updated_at: '2026-12-19T00:00:00.123456+00:00',
    });
    requestGet.mockResolvedValueOnce({ items: [], total: 0, page: 1, page_size: 20 });

    const response = await store.updateMetadata({
      dataset_title: '新标题',
      expected_updated_at: '2026-07-15T00:00:00.000000+00:00',
    });

    expect(requestJson).toHaveBeenCalledWith('/v1/datasets/dataset-a', {
      dataset_title: '新标题',
      expected_updated_at: '2026-07-15T00:00:00.000000+00:00',
    }, { method: 'PATCH' });
    expect(response.dataset_title).toBe('新标题');
    expect(store.detail.overview.dataset_title).toBe('新标题');
    expect(store.detail.overview.updated_at).toBe('2026-12-19T00:00:00.123456+00:00');
  });

  it('keeps the loaded overview untouched when another tab changed the metadata', async () => {
    setActivePinia(createPinia());
    const store = useDatasetsStore();
    store.selectedDatasetId = 'dataset-a';
    store.detailVisible = true;
    store.detail.overview = {
      dataset_id: 'dataset-a', dataset_title: '标签一保存的标题',
      updated_at: '2026-12-19T00:00:00.123456+00:00',
    };
    const conflict = Object.assign(new Error('数据集元数据已被其他页面修改，请载入最新内容后再保存'), {
      status: 409, code: 'dataset_metadata_conflict',
    });
    requestJson.mockRejectedValueOnce(conflict);

    await expect(store.updateMetadata({
      dataset_title: '标签二的草稿',
      expected_updated_at: '2026-07-15T00:00:00.000000+00:00',
    })).rejects.toBe(conflict);

    expect(store.detail.overview.dataset_title).toBe('标签一保存的标题');
    expect(store.error).toBe('');
  });

  const metadataStubs = {
    DetailDrawer: { template: '<div><slot /></div>' },
    AppTable: { template: '<div><slot /></div>' },
    StatusTag: { template: '<span />' },
    'el-tabs': { template: '<div><slot /></div>' },
    'el-tab-pane': { template: '<section><slot name="label" /><slot /></section>' },
    'el-table-column': { template: '<div />' },
    'el-tooltip': { template: '<span><slot /></span>' },
    'el-button': {
      props: ['disabled', 'loading'],
      template: '<button :disabled="disabled">{{ loading ? "保存中" : "" }}<slot /></button>',
    },
    'el-form': { template: '<form><slot /></form>' },
    'el-form-item': { template: '<div><slot /></div>' },
    'el-input': {
      props: ['modelValue'],
      emits: ['update:modelValue'],
      template: '<input :value="modelValue" @input="$emit(\'update:modelValue\', $event.target.value)" />',
    },
    'el-alert': { props: ['title'], template: '<div role="alert">{{ title }}</div>' },
    'el-dialog': { template: '<div><slot /></div>' },
    'el-descriptions': { template: '<div><slot /></div>' },
    'el-descriptions-item': { template: '<div><slot /></div>' },
    'el-empty': { template: '<div />' },
    'el-checkbox': { template: '<span />' },
    'el-checkbox-group': { template: '<span><slot /></span>' },
    'el-pagination': { template: '<div />' },
    'el-tag': { template: '<span />' },
  };

  function mountMetadataDrawer(props = {}) {
    const wrapper = mount(DatasetDetailDrawer, {
      props: {
        visible: true,
        datasetId: 'dataset-a',
        detail: {
          overview: {
            dataset_id: 'dataset-a', dataset_code: 'DS-A', dataset_title: '旧标题',
            description: '旧描述', keywords: ['云'],
            updated_at: '2026-12-19T00:00:00.100000+00:00',
          },
        },
        ...props,
      },
      global: { stubs: metadataStubs },
    });
    wrappers.push(wrapper);
    return wrapper;
  }

  function buttonByText(wrapper, text) {
    const button = wrapper.findAll('button').find((item) => item.text().includes(text));
    expect(button, `button ${text}`).toBeTruthy();
    return button;
  }

  it('shows an inline error with request ID on save failure, keeps the draft, and closes after retry', async () => {
    const saveMetadata = vi.fn()
      .mockRejectedValueOnce(Object.assign(new Error('服务器内部错误，请稍后重试'), {
        status: 500, requestId: 'req-meta-500',
      }))
      .mockResolvedValueOnce({ dataset_id: 'dataset-a', dataset_title: '我的草稿' });
    const wrapper = mountMetadataDrawer({ saveMetadata });

    await buttonByText(wrapper, '编辑元数据').trigger('click');
    const titleInput = wrapper.get('.metadata-form input');
    await titleInput.setValue('我的草稿');
    await buttonByText(wrapper, '保存').trigger('click');
    await flushPromises();

    expect(saveMetadata).toHaveBeenCalledWith(expect.objectContaining({
      dataset_title: '我的草稿',
      expected_updated_at: '2026-12-19T00:00:00.100000+00:00',
    }));
    expect(wrapper.get('[data-testid="metadata-error"]').text()).toContain('请求 ID：req-meta-500');
    expect(wrapper.find('.metadata-form').exists()).toBe(true);
    expect(wrapper.get('.metadata-form input').element.value).toBe('我的草稿');

    await buttonByText(wrapper, '保存').trigger('click');
    await flushPromises();

    expect(saveMetadata).toHaveBeenCalledTimes(2);
    expect(wrapper.find('.metadata-form').exists()).toBe(false);
  });

  it('keeps the draft on conflict and offers loading the latest content', async () => {
    const saveMetadata = vi.fn().mockRejectedValueOnce(Object.assign(
      new Error('数据集元数据已被其他页面修改，请载入最新内容后再保存'),
      { status: 409, code: 'dataset_metadata_conflict' },
    ));
    const reloadDetail = vi.fn().mockResolvedValue(undefined);
    const wrapper = mountMetadataDrawer({ saveMetadata, reloadDetail });

    await buttonByText(wrapper, '编辑元数据').trigger('click');
    await wrapper.get('.metadata-form input').setValue('标签二草稿');
    await buttonByText(wrapper, '保存').trigger('click');
    await flushPromises();

    expect(wrapper.get('[data-testid="metadata-error"]').text())
      .toContain('数据集元数据已被其他页面修改，请载入最新内容后再保存');
    expect(wrapper.get('.metadata-form input').element.value).toBe('标签二草稿');
    await wrapper.get('[data-testid="metadata-reload"]').trigger('click');
    await flushPromises();
    expect(reloadDetail).toHaveBeenCalledTimes(1);
    expect(wrapper.find('.metadata-form').exists()).toBe(false);
  });

  it('hides dataset write actions when the operator lacks operate permission', () => {
    const wrapper = mountMetadataDrawer({ writeEnabled: false });

    expect(wrapper.text()).not.toContain('编辑元数据');
    expect(wrapper.find('[data-testid="delete-dataset"]').exists()).toBe(false);
    expect(wrapper.find('.dataset-access-control').exists()).toBe(false);
    expect(wrapper.text()).toContain('旧标题');
  });
});
