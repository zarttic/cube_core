import { flushPromises, mount } from '@vue/test-utils';
import { beforeEach, describe, expect, it, vi } from 'vitest';

vi.mock('@/api/client', () => ({ requestGet: vi.fn(), requestPost: vi.fn(), requestJson: vi.fn() }));

import { requestGet } from '@/api/client';
import CarbonAggregateDialog from '@/views/quality/CarbonAggregateDialog.vue';
import PartitionQualityDrawer from '@/views/quality/PartitionQualityDrawer.vue';

const aggregatePayload = {
  dataset: { dataset_id: 'ds-carbon', dataset_title: 'TanSat XCO2 数据集' },
  output_versions: [
    { output_version: 'ov-1', batch_id: 'partition-run-carbon-1', grid_type: 'isea4h', grid_level: 6 },
    { output_version: 'ov-2', batch_id: 'partition-run-carbon-2', grid_type: 'isea4h', grid_level: 5 },
  ],
  selected: {
    output_version: 'ov-1', batch_id: 'partition-run-carbon-1', grid_type: 'isea4h', grid_level: 6,
    quality_status: 'pass', month: '2017-03', satellite: 'TanSat', grid_type_label: '六边形格网',
  },
  months: ['2017-03'],
  satellites: ['TanSat'],
  pagination: { page: 1, page_size: 20, total: 84, total_pages: 5 },
  rows: [
    {
      satellite: 'TanSat', month: '2017-03', grid_type: 'isea4h', grid_level: 6, space_code: '10413',
      valid_count: 12, missing_count: 0, weight: 12, aggregate_xco2: 0.000410435671488444,
      reference_xco2: 0.000410435671488444, delta: 0, consistent: true,
    },
  ],
  summary: {
    index_count: 12, valid_count: 12, missing_count: 0, weight: 12, aggregate_xco2: 0.000410435671488444,
    reference_xco2: 0.000410435671488444, delta: 0, consistent: true, cell_count: 1,
    consistent_cell_count: 1, inconsistent_cell_count: 0, tolerance: 1e-12,
  },
  weight_policy: '源记录带有 weight 时按 weight 加权，否则每条有效观测按 1.0 等权；参考值为有效观测等权均值。',
};

const dialogStubs = {
  'el-dialog': { props: ['modelValue'], template: '<div v-if="modelValue"><slot /></div>' },
  'el-select': { template: '<div><slot /></div>' },
  'el-option': { props: ['label'], template: '<span>{{ label }}</span>' },
  'el-tag': { template: '<span><slot /></span>' },
  'el-table': { props: ['data'], template: '<div><slot /></div>' },
  'el-table-column': { props: ['label'], template: '<div>{{ label }}<slot :row="{ grid_level: 6 }" /></div>' },
  'el-alert': { props: ['title'], template: '<div>{{ title }}</div>' },
  'el-empty': { props: ['description'], template: '<div>{{ description }}</div>' },
  'el-pagination': {
    props: ['total', 'currentPage', 'pageSize'],
    emits: ['current-change', 'size-change'],
    template: '<div data-testid="pagination-stub"><span class="pg-total">{{ total }}</span><button type="button" class="pg-next" @click="$emit(\'current-change\', 2)">next</button><button type="button" class="pg-size" @click="$emit(\'size-change\', 50)">size50</button></div>',
  },
};

beforeEach(() => {
  vi.clearAllMocks();
});

describe('CarbonAggregateDialog', () => {
  it('loads monthly aggregates with the dataset and output version from the quality detail', async () => {
    requestGet.mockResolvedValue(aggregatePayload);
    const wrapper = mount(CarbonAggregateDialog, {
      props: { modelValue: true, datasetId: 'ds-carbon', outputVersion: 'ov-1' },
      global: { stubs: dialogStubs },
    });
    await flushPromises();
    expect(requestGet).toHaveBeenCalledTimes(1);
    const url = String(requestGet.mock.calls[0][0]);
    expect(url).toContain('/v1/partition/carbon/monthly-aggregates?');
    expect(url).toContain('dataset_id=ds-carbon');
    expect(url).toContain('output_version=ov-1');
    expect(url).toContain('page=1');
    expect(url).toContain('page_size=20');
    const summary = wrapper.get('[data-testid="carbon-aggregate-summary"]').text();
    expect(summary).toContain('有效观测：12');
    expect(summary).toContain('缺测值：0');
    expect(summary).toContain('权重：12.0');
    expect(summary).toContain('一致格网：1/1');
    expect(summary).toContain('一致');
  });

  it('re-requests aggregates for the selected output version', async () => {
    requestGet.mockResolvedValue(aggregatePayload);
    const wrapper = mount(CarbonAggregateDialog, {
      props: { modelValue: true, datasetId: 'ds-carbon', outputVersion: 'ov-1' },
      global: { stubs: dialogStubs },
    });
    await flushPromises();
    await wrapper.setProps({ outputVersion: 'ov-2' });
    await flushPromises();
    expect(requestGet).toHaveBeenCalledTimes(2);
    expect(String(requestGet.mock.calls[1][0])).toContain('output_version=ov-2');
  });

  it('requests only the selected page from the backend when paging', async () => {
    requestGet.mockResolvedValue(aggregatePayload);
    const wrapper = mount(CarbonAggregateDialog, {
      props: { modelValue: true, datasetId: 'ds-carbon', outputVersion: 'ov-1' },
      global: { stubs: dialogStubs },
    });
    await flushPromises();
    expect(wrapper.get('.pg-total').text()).toBe('84');

    await wrapper.get('.pg-next').trigger('click');
    await flushPromises();
    expect(requestGet).toHaveBeenCalledTimes(2);
    expect(String(requestGet.mock.calls[1][0])).toContain('page=2');
    expect(String(requestGet.mock.calls[1][0])).toContain('page_size=20');

    await wrapper.get('.pg-size').trigger('click');
    await flushPromises();
    expect(requestGet).toHaveBeenCalledTimes(3);
    const sizeUrl = String(requestGet.mock.calls[2][0]);
    expect(sizeUrl).toContain('page_size=50');
    expect(sizeUrl).toContain('page=1');
  });
});

describe('PartitionQualityDrawer carbon aggregate entry', () => {
  function detailFor(dataType) {
    return {
      partition_run_id: 'partition-run-carbon-1',
      summary: { band_count: 1, partitioned_count: 1, quality_pass_count: 1 },
      datasets: [{
        dataset_id: 'ds-carbon', dataset_code: 'TANSAT', dataset_title: 'TanSat XCO2 数据集',
        data_type: dataType, scenes: [],
        quality_runs: [{
          quality_run_id: 'qr-carbon-1', dataset_id: 'ds-carbon', dataset_code: 'TANSAT',
          dataset_title: 'TanSat XCO2 数据集', output_version: 'ov-1', status: 'pass',
          results_complete: true, items: [{ rule_code: 'carbon_xco2_range', status: 'pass', finding_count: 0 }],
        }],
      }],
    };
  }

  const drawerGlobal = {
    stubs: {
      DetailDrawer: { template: '<div><slot /></div>' },
      StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
      'el-button': { template: '<button><slot /></button>' },
      'el-tree': { template: '<div />' },
      'el-tag': { template: '<span><slot /></span>' },
      'el-dialog': { template: '<div><slot /></div>' },
    },
  };

  it('shows the monthly aggregate entry for a carbon quality run and opens it with that version', async () => {
    const stub = {
      props: ['modelValue', 'datasetId', 'outputVersion'],
      template: '<div data-testid="carbon-dialog-stub" />',
    };
    const wrapper = mount(PartitionQualityDrawer, {
      props: { visible: true, detail: detailFor('carbon') },
      global: { stubs: { ...drawerGlobal.stubs, CarbonAggregateDialog: stub } },
    });
    const button = wrapper.get('[data-testid="open-carbon-aggregates-qr-carbon-1"]');
    expect(button.text()).toContain('月度聚合核对');
    await button.trigger('click');
    const dialog = wrapper.findComponent(stub);
    expect(dialog.exists()).toBe(true);
    expect(dialog.props('datasetId')).toBe('ds-carbon');
    expect(dialog.props('outputVersion')).toBe('ov-1');
  });

  it('does not show the monthly aggregate entry for non-carbon datasets', () => {
    const wrapper = mount(PartitionQualityDrawer, {
      props: { visible: true, detail: detailFor('optical') },
      global: drawerGlobal,
    });
    expect(wrapper.find('[data-testid="open-carbon-aggregates-qr-carbon-1"]').exists()).toBe(false);
    expect(wrapper.find('[data-testid="carbon-aggregate-fallback-actions"]').exists()).toBe(false);
  });
});
