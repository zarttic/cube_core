import { describe, expect, it } from 'vitest';
import { mount } from '@vue/test-utils';
import { h } from 'vue';

import PartitionQualityDrawer from '@/views/quality/PartitionQualityDrawer.vue';

// Renders el-tree's scoped slot recursively so node rows can be asserted on.
const treeStub = {
  props: ['data'],
  setup(props, { slots }) {
    const renderNode = (node) => h('div', { class: 'quality-tree-stub' }, [
      slots.default?.({ data: node }),
      ...(node.children || []).map(renderNode),
    ]);
    return () => h('div', props.data.map(renderNode));
  },
};

describe('PartitionQualityDrawer', () => {
  it('shows submission history with parameters and differences for a merged record', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-merged',
          summary: { band_count: 1, partitioned_count: 1 },
          submissions: [
            {
              submission_id: 'submission-1', attempt_no: 1, requested_by: 'alice', status: 'completed',
              created_at: '2026-09-29T08:00:00+08:00',
              parameters: { datasets: [{ dataset_id: 'dataset-a', grid: { grid_type: 'geohash', requested_grid_level: 4 } }] },
              changes: { identical: false, first: true, fields: [] },
              outputs: [{ dataset_id: 'dataset-a', output_version: 'output-1', quality_status: 'pass', grid_cell_count: 120 }],
            },
            {
              submission_id: 'submission-2', attempt_no: 2, requested_by: 'bob', status: 'running',
              created_at: '2026-09-29T09:30:00+08:00',
              parameters: { datasets: [{ dataset_id: 'dataset-a', grid: { grid_type: 'geohash', requested_grid_level: 5 } }] },
              changes: { identical: false, fields: [
                { field: 'datasets.dataset-a|.grid.requested_grid_level', before: 4, after: 5 },
                { field: 'worker_container_limit', before: 0, after: 2 },
              ] },
              outputs: [],
            },
          ],
          datasets: [],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    const history = wrapper.get('[data-testid="partition-submissions"]');
    expect(history.text()).toContain('剖分提交历史 2 次');
    expect(history.text()).toContain('#1 · alice');
    expect(history.text()).toContain('经纬度格网 · 层级 4');
    expect(history.text()).toContain('质检通过 · 120 格元');
    expect(history.text()).toContain('#2 · bob');
    const changes = wrapper.get('[data-testid="partition-submission-changes-2"]');
    expect(changes.text()).toContain('格网层级：4 → 5');
    expect(changes.text()).toContain('容器限制：无限制 → 2');
    expect(changes.text()).not.toContain('dataset-a');
  });

  it('keeps the dataset prefix in change labels for multi-dataset records', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-multi',
          summary: {},
          datasets: [],
          submissions: [{
            submission_id: 'submission-multi', attempt_no: 1, requested_by: 'alice', status: 'completed',
            parameters: { datasets: [{ dataset_id: 'dataset-a' }, { dataset_id: 'dataset-b' }] },
            changes: { identical: false, fields: [
              { field: 'datasets.dataset-b|.grid.requested_grid_level', before: 1, after: 2 },
            ] },
            outputs: [],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    expect(wrapper.get('[data-testid="partition-submission-changes-1"]').text()).toContain('dataset-b 格网层级：1 → 2');
  });

  it('shows automatic quality rule results for the partition batch', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-1',
          status: 'completed',
          summary: { band_count: 1, partitioned_count: 1, quality_pass_count: 1 },
          partition_compute_timing: { elapsed_sec: 2.883303 },
          partition_method_timings: {
            logical: null,
            entity: {
              partition_method: 'entity', batch_scope: 'single_scene', scene_count: 1,
              elapsed_sec: 2.883303, basis: 'entity_compute_union',
            },
          },
          partition_write_timing: { elapsed_sec: 16.739349 },
          partition_execution_timing: { elapsed_sec: 5.90695 },
          partition_timing: { elapsed_sec: 61.980407, worker_count: 2 },
          datasets: [{
            dataset_id: 'dataset-1', dataset_code: 'CARBON-1', scenes: [],
            quality_runs: [{
              quality_run_id: 'quality-run-1', output_version: 'output-1', status: 'pass', results_complete: true,
              metrics: { checked_grid_count: 120, quality_elapsed_sec: 2, grid_throughput_per_sec: 60 },
              items: [{ rule_code: 'carbon_schema', status: 'pass', finding_count: 0 }],
            }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    expect(wrapper.get('[data-testid="partition-quality-items"]').text()).toContain('自动质检项');
    expect(wrapper.get('[data-testid="partition-timing"]').text()).toContain('剖分耗时');
    expect(wrapper.get('[data-testid="partition-timing"]').text()).toContain('2.883 秒');
    expect(wrapper.get('[data-testid="partition-timing"]').text()).not.toContain('写库耗时');
    expect(wrapper.get('[data-testid="partition-timing"]').text()).not.toContain('16.739 秒');
    expect(wrapper.get('[data-testid="partition-timing"]').text()).not.toContain('5.907 秒');
    expect(wrapper.get('[data-testid="partition-timing"]').text()).not.toContain('计时起点');
    expect(wrapper.get('[data-testid="partition-timing"]').text()).not.toContain('Worker 计时记录');
    expect(wrapper.get('[data-testid="quality-throughput-quality-run-1"]').text()).toContain('60.00 格网/秒');
    expect(wrapper.get('[data-testid="quality-throughput-quality-run-1"]').text()).toContain('120');
    expect(wrapper.text()).toContain('CARBON-1');
    expect(wrapper.text()).toContain('碳卫星数据结构');
    expect(wrapper.text()).toContain('未发现问题');
    expect(wrapper.text()).not.toContain('提交批次质检');
    expect(wrapper.text()).not.toContain('输出版本');
    expect(wrapper.text()).not.toContain('运行 ID');
    expect(wrapper.text()).not.toContain('output-1');
    expect(wrapper.text()).not.toContain('quality-run-1');
  });

  it('sorts and paginates submission and attempt histories newest first', async () => {
    const submissions = Array.from({ length: 12 }, (_, index) => ({
      submission_id: `submission-${index + 1}`,
      attempt_no: index + 1,
      requested_by: 'alice',
      status: 'completed',
      created_at: `2026-09-29T${String(index).padStart(2, '0')}:00:00+08:00`,
      parameters: { datasets: [] },
      changes: { fields: [] },
      outputs: [],
    }));
    const attempts = Array.from({ length: 12 }, (_, index) => ({
      task_id: `task-${index + 1}`,
      attempt_no: index + 1,
      operation: 'auto_run',
      status: 'succeeded',
      error_message: null,
    }));
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-history',
          summary: {},
          submissions,
          attempts,
          datasets: [],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    expect(wrapper.find('[data-testid="partition-submission-12"]').exists()).toBe(true);
    expect(wrapper.find('[data-testid="partition-submission-8"]').exists()).toBe(true);
    expect(wrapper.find('[data-testid="partition-submission-7"]').exists()).toBe(false);
    expect(wrapper.find('[data-testid="partition-submission-1"]').exists()).toBe(false);
    expect(wrapper.get('[data-testid="submission-pagination"]').text()).toContain('1 / 3');
    expect(wrapper.find('[data-testid="partition-attempt-12"]').exists()).toBe(true);
    expect(wrapper.find('[data-testid="partition-attempt-1"]').exists()).toBe(false);
    expect(wrapper.get('[data-testid="attempt-pagination"]').text()).toContain('1 / 3');

    await wrapper.get('[data-testid="submission-next"]').trigger('click');
    expect(wrapper.get('[data-testid="submission-pagination"]').text()).toContain('2 / 3');
    expect(wrapper.find('[data-testid="partition-submission-7"]').exists()).toBe(true);
    expect(wrapper.find('[data-testid="partition-submission-3"]').exists()).toBe(true);
    expect(wrapper.find('[data-testid="partition-submission-12"]').exists()).toBe(false);

    await wrapper.get('[data-testid="submission-next"]').trigger('click');
    expect(wrapper.get('[data-testid="submission-pagination"]').text()).toContain('3 / 3');
    expect(wrapper.find('[data-testid="partition-submission-2"]').exists()).toBe(true);
    expect(wrapper.find('[data-testid="partition-submission-1"]').exists()).toBe(true);

    await wrapper.get('[data-testid="attempt-next"]').trigger('click');
    await wrapper.get('[data-testid="attempt-next"]').trigger('click');
    expect(wrapper.get('[data-testid="attempt-pagination"]').text()).toContain('3 / 3');
    expect(wrapper.find('[data-testid="partition-attempt-1"]').exists()).toBe(true);
  });

  it('shows pure entity elapsed only after completion and keeps the worker window distinct', () => {
    const mountDrawer = (status) => mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-window',
          status,
          summary: { band_count: 1, partitioned_count: 1 },
          partition_method_timings: {
            logical: null,
            entity: {
              partition_method: 'entity', batch_scope: 'single_scene', scene_count: 1,
              elapsed_sec: 14.917, basis: 'entity_compute_union',
              worker_elapsed_sec: 20.5, driver_elapsed_sec: 22.1, worker_count: 10,
            },
          },
          partition_worker_timing: {
            scope: 'partition_workers',
            elapsed_sec: 20.5,
            started_at: '2026-11-17T19:12:57+08:00',
            finished_at: '2026-11-17T19:13:17+08:00',
            worker_count: 10,
          },
          partition_compute_timing: { elapsed_sec: 6.889 },
          datasets: [],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    const completed = mountDrawer('completed');
    const entity = completed.get('[data-testid="partition-entity-timing"]').text();
    expect(entity).toContain('剖分耗时');
    expect(entity).toContain('14.917 秒');
    expect(entity).not.toContain('20.5');
    expect(entity).not.toContain('6.889');
    expect(completed.get('[data-testid="partition-worker-window-timing"]').text()).toContain('Worker 总耗时（含下载与上传）');
    expect(completed.get('[data-testid="partition-worker-window-timing"]').text()).toContain('20.500 秒');
    expect(completed.get('[data-testid="partition-worker-window-timing"]').text()).not.toContain('14.917');
    expect(completed.get('[data-testid="partition-timing"]').text()).not.toContain('6.889 秒');

    const running = mountDrawer('running').get('[data-testid="partition-timing"]').text();
    expect(running).toContain('剖分耗时');
    expect(running).toContain('等待剖分完成');
    expect(running).not.toContain('14.917 秒');
    expect(running).not.toContain('20.500 秒');
  });

  it('shows per-scene entity timings for multi-scene batches when present', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-multi-scene',
          status: 'completed',
          summary: { band_count: 40, partitioned_count: 40 },
          partition_method_timings: {
            logical: {
              partition_method: 'logical', batch_scope: 'mixed_method_batch', scene_count: 10,
              elapsed_sec: null, worker_elapsed_sec: 3.25, driver_elapsed_sec: 9.99,
            },
            entity: {
              partition_method: 'entity', batch_scope: 'multi_scene_batch', scene_count: 10,
              elapsed_sec: null, worker_elapsed_sec: 81.547,
              scene_timings: [
                { scene_id: 'scene-a', elapsed_sec: 41.547 },
                { scene_id: 'scene-b', elapsed_sec: 40, scene_key: 'GF1-20260711' },
              ],
            },
          },
          datasets: [{
            dataset_id: 'dataset-1', dataset_code: 'OPT-1', dataset_title: '光学数据集',
            scenes: [{ scene_id: 'scene-a', scene_key: 'GF1-20260710' }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    const entity = wrapper.get('[data-testid="partition-entity-timing"]');
    const sceneA = entity.get('[data-testid="partition-scene-timing-scene-a"]');
    const sceneB = entity.get('[data-testid="partition-scene-timing-scene-b"]');
    expect(sceneA.text()).toContain('GF1-20260710');
    expect(sceneA.text()).not.toContain('scene-a');
    expect(sceneA.text()).toContain('41.547 秒');
    expect(sceneB.text()).toContain('GF1-20260711');
    expect(sceneB.text()).not.toContain('scene-b');
    expect(sceneB.text()).toContain('40.000 秒');
    expect(entity.text()).not.toContain('81.547');
    const worker = wrapper.get('[data-testid="partition-worker-window-timing"]').text();
    expect(worker).toContain('Worker 总耗时（含下载与上传）');
    expect(worker).toContain('81.547 秒');
    const logical = wrapper.get('[data-testid="partition-logical-timing"]').text();
    expect(logical).toContain('逻辑剖分耗时');
    expect(logical).toContain('3.250 秒');
    expect(logical).not.toContain('9.99');
    expect(logical).not.toContain('驱动');
    expect(logical).not.toContain('41.547');
  });

  it('hides the entity card on purely logical batches and shows logical worker elapsed', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-logical',
          status: 'completed',
          summary: { band_count: 10, partitioned_count: 10 },
          partition_method_timings: {
            logical: {
              partition_method: 'logical', batch_scope: 'single_scene', scene_count: 1,
              elapsed_sec: null, worker_elapsed_sec: 5.5, driver_elapsed_sec: 9.99,
            },
            entity: null,
          },
          partition_worker_timing: { scope: 'partition_workers', elapsed_sec: 5.5 },
          datasets: [],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    expect(wrapper.find('[data-testid="partition-entity-timing"]').exists()).toBe(false);
    const logical = wrapper.get('[data-testid="partition-logical-timing"]').text();
    expect(logical).toContain('逻辑剖分耗时');
    expect(logical).toContain('5.500 秒');
    expect(logical).not.toContain('9.99');
    expect(wrapper.get('[data-testid="partition-worker-window-timing"]').text()).toContain('Worker 总耗时（含下载与上传）');
    expect(wrapper.get('[data-testid="partition-worker-window-timing"]').text()).toContain('5.500 秒');
  });

  it('falls back to the scene id when no scene key is available', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-scene-fallback',
          status: 'completed',
          summary: { band_count: 2, partitioned_count: 2 },
          partition_method_timings: {
            logical: null,
            entity: {
              partition_method: 'entity', batch_scope: 'multi_scene_batch', scene_count: 2,
              elapsed_sec: null,
              scene_timings: [
                { scene_id: 'scene-no-key', elapsed_sec: 4.25 },
                { scene_id: 'scene-keyed', elapsed_sec: 3.5 },
              ],
            },
          },
          datasets: [{
            dataset_id: 'dataset-1', dataset_code: 'OPT-1', dataset_title: '光学数据集',
            scenes: [{ scene_id: 'scene-keyed', scene_key: 'GF1-KEY' }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    const fallback = wrapper.get('[data-testid="partition-scene-timing-scene-no-key"]').text();
    expect(fallback).toContain('scene-no-key');
    expect(fallback).toContain('4.250 秒');
    const keyed = wrapper.get('[data-testid="partition-scene-timing-scene-keyed"]').text();
    expect(keyed).toContain('GF1-KEY');
    expect(keyed).not.toContain('scene-keyed');
    expect(keyed).toContain('3.500 秒');
  });

  it('reports missing entity evidence for multi-scene batches without falling back to worker timing', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-multi-missing',
          status: 'completed',
          summary: { band_count: 40, partitioned_count: 40 },
          partition_method_timings: {
            logical: null,
            entity: {
              partition_method: 'entity', batch_scope: 'multi_scene_batch', scene_count: 10,
              elapsed_sec: null, worker_elapsed_sec: 81.547,
            },
          },
          partition_worker_timing: { scope: 'partition_workers', elapsed_sec: 81.547 },
          partition_compute_timing: { elapsed_sec: 6.889 },
          datasets: [],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    const entity = wrapper.get('[data-testid="partition-entity-timing"]').text();
    expect(entity).toContain('无分景计时记录');
    expect(entity).not.toContain('81.547');
    expect(entity).not.toContain('6.889');
    expect(wrapper.get('[data-testid="partition-worker-window-timing"]').text()).toContain('81.547 秒');
  });

  it('reports missing entity elapsed without falling back to worker or driver timings', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-missing',
          status: 'completed',
          summary: { band_count: 1, partitioned_count: 1 },
          partition_method_timings: {
            logical: null,
            entity: {
              partition_method: 'entity', batch_scope: 'single_scene', scene_count: 1,
              elapsed_sec: null, worker_elapsed_sec: 7.25, driver_elapsed_sec: 9.5,
            },
          },
          partition_worker_timing: { scope: 'partition_workers', elapsed_sec: 7.25 },
          partition_compute_timing: { elapsed_sec: 2.5 },
          datasets: [],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    const entity = wrapper.get('[data-testid="partition-entity-timing"]').text();
    expect(entity).toContain('无计时记录');
    expect(entity).not.toContain('7.25');
    expect(entity).not.toContain('2.5');
    expect(wrapper.get('[data-testid="partition-worker-window-timing"]').text()).toContain('7.250 秒');
  });

  it('allows failed quality units to be repartitioned and exported', async () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-1',
          summary: { band_count: 1, partitioned_count: 1, quality_failed_count: 1 },
          datasets: [{
            dataset_id: 'dataset-1', dataset_code: 'RADAR-1', scenes: [],
            quality_runs: [{
            quality_run_id: 'quality-run-1', output_version: 'output-1', status: 'fail', results_complete: true,
              execution_error: 'quality rule execution failed (RuntimeError: source object does not exist or cannot be opened)',
              error_logs: [{
                error_code: 'source_object_unreadable', message: 'source object does not exist or cannot be opened',
                source_asset_id: 'asset-1', field: 'source_uri', context: { reason: 'RasterioIOError' },
              }],
              items: [{ rule_code: 'asset_readability', status: 'fail', finding_count: 1 }],
            }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button @click="$emit(\'click\')"><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    await wrapper.findAll('button').find((button) => button.text() === '重新提交失败数据剖分').trigger('click');
    expect(wrapper.emitted('retry-failed-partition').length).toBeGreaterThan(0);
    expect(wrapper.get('[data-testid="quality-failure-log-quality-run-1"]').text()).toContain('失败日志');
    expect(wrapper.get('[data-testid="quality-failure-log-quality-run-1"]').classes()).toContain('quality-log-failure');
    expect(wrapper.text()).toContain('质检规则执行失败');
    expect(wrapper.text()).toContain('源数据不存在或无法打开');
    expect(wrapper.text()).toContain('源数据无法读取');
    expect(wrapper.text()).toContain('源数据：asset-1');
    expect(wrapper.text()).toContain('具体原因');
    expect(wrapper.text()).toContain('栅格文件读取异常');
    expect(wrapper.text()).not.toContain('source object does not exist or cannot be opened');
    await wrapper.findAll('button').find((button) => button.text() === '导出质检结果').trigger('click');
    expect(wrapper.emitted('export-quality-errors')[0][0]).toMatchObject({ quality_run_id: 'quality-run-1' });
  });

  it('restores quality export for a passed run and exposes force stop for an active batch', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-active', status: 'running',
          summary: { band_count: 1, partitioned_count: 1, quality_pass_count: 1 },
          datasets: [{
            dataset_id: 'dataset-1', dataset_code: 'OPTICAL-1', scenes: [],
            quality_runs: [{ quality_run_id: 'quality-run-pass', status: 'pass', results_complete: true, items: [] }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button @click="$emit(\'click\')"><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    expect(wrapper.get('[data-testid="force-cancel-partition"]').text()).toContain('强制终止剖分');
    expect(wrapper.get('[data-testid="quality-export-content-quality-run-pass"]').text()).toContain('导出质检结果');
  });

  it('shows a detail load error with a retry action and keeps existing detail visible on refresh failure', async () => {
    const stubs = {
      DetailDrawer: { template: '<div><slot /></div>' },
      StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
      'el-button': { inheritAttrs: false, emits: ['click'], template: '<button v-bind="$attrs" @click="$emit(\'click\')"><slot /></button>' },
      'el-tree': { template: '<div />' },
    };
    const failed = mount(PartitionQualityDrawer, {
      props: { visible: true, error: '服务器内部错误，请根据请求 ID 联系管理员（请求 ID：detail-500）', detail: null },
      global: { stubs },
    });
    expect(failed.get('[data-testid="partition-detail-error"]').text()).toContain('detail-500');
    await failed.get('[data-testid="partition-detail-retry"]').trigger('click');
    expect(failed.emitted('retry-detail')).toHaveLength(1);

    const partial = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        error: '请求超时；当前显示的是上次加载的内容',
        detail: { partition_run_id: 'partition-run-partial', status: 'completed', summary: { band_count: 1 }, datasets: [] },
      },
      global: { stubs },
    });
    expect(partial.get('[data-testid="partition-detail-error"]').text()).toContain('上次加载的内容');
    expect(partial.text()).toContain('关联数据集');
    expect(partial.text()).toContain('完成剖分');
  });

  it('requires confirmation before force-cancelling the active partition run', async () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: { partition_run_id: 'partition-run-active', status: 'running', summary: { band_count: 2 }, datasets: [] },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { inheritAttrs: false, emits: ['click'], template: '<button v-bind="$attrs" @click="$emit(\'click\')"><slot /></button>' },
          'el-tree': { template: '<div />' },
          'el-dialog': {
            props: ['modelValue', 'title'],
            emits: ['update:modelValue'],
            template: '<div v-if="modelValue" class="dialog-stub"><h3>{{ title }}</h3><slot /><slot name="footer" /></div>',
          },
        },
      },
    });

    await wrapper.get('[data-testid="force-cancel-partition"]').trigger('click');
    expect(wrapper.emitted('cancel-partition')).toBeUndefined();
    expect(wrapper.text()).toContain('强制终止剖分？');
    expect(wrapper.text()).toContain('执行中的任务可能稍后才停止');
    expect(wrapper.text()).toContain('取消提交后不能撤销');

    await wrapper.findAll('button').find((button) => button.text() === '暂不终止').trigger('click');
    expect(wrapper.emitted('cancel-partition')).toBeUndefined();

    await wrapper.get('[data-testid="force-cancel-partition"]').trigger('click');
    await wrapper.get('[data-testid="force-cancel-confirm-button"]').trigger('click');
    expect(wrapper.emitted('cancel-partition')).toHaveLength(1);
  });

  it('opens the selected quality run issue details from its result card', async () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-issues',
          summary: { band_count: 1, quality_failed_count: 1 },
          datasets: [{
            dataset_id: 'dataset-issue', dataset_code: 'OPTICAL-ISSUE', scenes: [],
            quality_runs: [{
              quality_run_id: 'quality-run-issue', output_version: 'output-issue', status: 'fail',
              results_complete: true, items: [],
            }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { inheritAttrs: false, emits: ['click'], template: '<button v-bind="$attrs" @click="$emit(\'click\')"><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    await wrapper.get('[data-testid="quality-view-issues-quality-run-issue"]').trigger('click');
    expect(wrapper.emitted('open-quality-detail')[0][0]).toMatchObject({
      quality_run_id: 'quality-run-issue',
      dataset_id: 'dataset-issue',
      output_version: 'output-issue',
    });
  });

  it('keeps the existing repartition action available after cancellation', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: { partition_run_id: 'partition-run-cancelled', status: 'cancelled', summary: {}, datasets: [], attempts: [{ status: 'cancelled' }] },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    expect(wrapper.get('[data-testid="retry-partition"]').text()).toContain('重新提交失败数据剖分');
  });

  it('shows the associated dataset and hides stale failure details while a new run is active', async () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-2',
          status: 'running',
          partition_timing: { scope: 'partition_to_ingest', elapsed_sec: null, worker_count: 2 },
          datasets: [{
            dataset_id: 'dataset-2', dataset_code: 'OPTICAL-2', dataset_title: '光学数据集二', scenes: [],
            quality_runs: [{
              quality_run_id: 'quality-run-2', output_version: 'output-2', status: 'running',
              metrics: { checked_grid_count: 0, quality_elapsed_sec: null, grid_throughput_per_sec: null },
              execution_error: 'old failure should not be shown',
              items: [{ rule_code: 'asset_readability', status: 'error', execution_error: 'old rule error' }],
            }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button @click="$emit(\'click\')"><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    expect(wrapper.get('[data-testid="quality-dataset-associations"]').text()).toContain('光学数据集二');
    expect(wrapper.get('[data-testid="partition-timing"]').text()).toContain('等待剖分完成');
    expect(wrapper.get('[data-testid="quality-throughput-quality-run-2"]').text()).toContain('等待质检完成');
    expect(wrapper.text()).not.toContain('编码：');
    expect(wrapper.text()).not.toContain('ID：');
    expect(wrapper.text()).not.toContain('OPTICAL-2');
    expect(wrapper.text()).not.toContain('dataset-2');
    expect(wrapper.text()).not.toContain('old failure should not be shown');
    expect(wrapper.text()).not.toContain('old rule error');
    expect(wrapper.find('[data-testid="quality-failure-log-quality-run-2"]').exists()).toBe(false);
  });

  it('labels a warning-only quality log as 告警日志 with warning styling', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-warn',
          summary: { band_count: 1, partitioned_count: 1, quality_pass_count: 1, quality_failed_count: 0 },
          datasets: [{
            dataset_id: 'dataset-warn', dataset_code: 'PRODUCT-1', scenes: [],
            quality_runs: [{
              quality_run_id: 'quality-run-warn', output_version: 'output-warn', status: 'warn', results_complete: true,
              items: [
                { rule_code: 'asset_crs', status: 'warn', finding_count: 1 },
                { rule_code: 'asset_readability', status: 'pass', finding_count: 0 },
              ],
              error_logs: [{
                error_code: 'crs_metadata_mismatch', message: 'declared CRS does not match the source raster CRS',
                source_asset_id: 'asset-warn', field: 'crs', context: { declared: 'EPSG:4326', actual: 'EPSG:32648' },
              }],
            }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    const log = wrapper.get('[data-testid="quality-failure-log-quality-run-warn"]');
    expect(log.text()).toContain('告警日志');
    expect(log.text()).not.toContain('失败日志');
    expect(log.classes()).toContain('quality-log-warning');
    expect(log.classes()).not.toContain('quality-log-failure');
    expect(log.text()).toContain('声明坐标系：EPSG:4326');
    expect(log.text()).toContain('实际坐标系：EPSG:32648');
  });

  it('labels band contract contexts as values instead of coordinate systems', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-radar-warn',
          summary: { band_count: 1, quality_pass_count: 1, quality_failed_count: 0 },
          datasets: [{
            dataset_id: 'dataset-radar', dataset_code: 'RADAR-S1-WIND', scenes: [],
            quality_runs: [{
              quality_run_id: 'quality-run-radar', output_version: 'output-radar', status: 'warn', results_complete: true,
              items: [{ rule_code: 'asset_crs', status: 'warn', finding_count: 1 }],
              error_logs: [{
                error_code: 'invalid_band_type', message: 'band_type must be polarization for radar data',
                source_asset_id: 'asset-s1-wind', band_code: 'RADAR_WindSpeed', field: 'band_type',
                context: { band_code: 'RADAR_WindSpeed', actual: 'variable', expected: 'polarization' },
              }],
            }],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': { template: '<div />' },
        },
      },
    });

    const log = wrapper.get('[data-testid="quality-failure-log-quality-run-radar"]');
    expect(log.text()).toContain('实际值：variable');
    expect(log.text()).toContain('期望值：polarization');
    expect(log.text()).toContain('波段：RADAR_WindSpeed');
    expect(log.text()).not.toContain('实际坐标系');
    expect(log.text()).not.toContain('band_code：');
  });

  it('shows only partition, quality and ingest progress on band tree nodes', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: {
        visible: true,
        detail: {
          partition_run_id: 'partition-run-warn',
          summary: { band_count: 1, quality_pass_count: 1 },
          datasets: [{
            dataset_id: 'dataset-warn', dataset_code: 'PRODUCT-1', dataset_title: '真实信息产品质检warn探针',
            scenes: [{
              scene_id: 'scene-warn', scene_name: 'real-accept-quality-warn-scene',
              source_load_batch_name: 'Controlled quality warn real-accept',
              bands: [{
                band_unit_id: 'band-warn', band_code: 'B1',
                partition_status: 'completed', quality_status: 'warn', ingest_status: 'pending',
              }],
            }],
            quality_runs: [],
          }],
        },
      },
      global: {
        stubs: {
          DetailDrawer: { template: '<div><slot /></div>' },
          StatusTag: { props: ['domain', 'value'], template: '<span class="tag">{{ domain }}:{{ value }}</span>' },
          'el-button': { template: '<button><slot /></button>' },
          'el-tree': treeStub,
        },
      },
    });

    expect(wrapper.text()).toContain('real-accept-quality-warn-scene');
    expect(wrapper.text()).toContain('来源 Controlled quality warn real-accept');
    const bandNode = wrapper.get('.quality-node-band');
    expect(bandNode.text()).toContain('partition:completed');
    expect(bandNode.text()).toContain('quality:warn');
    expect(bandNode.text()).toContain('ingest:pending');
    expect(bandNode.text()).not.toContain('等待手动入库');
    expect(wrapper.text()).not.toContain('质检通过，等待手动入库');
    expect(wrapper.text()).not.toContain('流程完成');
    expect(wrapper.text()).not.toContain('修复产物后重剖该波段');
  });
});
