import { describe, expect, it } from 'vitest';
import { mount } from '@vue/test-utils';

import QualityDetailDrawer from '@/views/quality/QualityDetailDrawer.vue';

const stubs = {
  DetailDrawer: { template: '<div><slot /></div>' },
  StatusTag: { props: ['value'], template: '<span>{{ value }}</span>' },
  AppTable: { template: '<div><slot /></div>' },
  'el-button': { inheritAttrs: false, emits: ['click'], template: '<button v-bind="$attrs" @click="$emit(\'click\')"><slot /></button>' },
  'el-descriptions': { template: '<div><slot /></div>' },
  'el-descriptions-item': { template: '<div><slot /></div>' },
  'el-tabs': { template: '<div><slot /></div>' },
  'el-tab-pane': { template: '<div><slot /></div>' },
  'el-empty': { props: ['description'], template: '<div class="empty-stub">{{ description }}</div>' },
  'el-tree': { template: '<div class="tree-stub" />' },
  'el-form': { template: '<form><slot /></form>' },
  'el-form-item': { props: ['label'], template: '<label>{{ label }}<slot /></label>' },
  'el-select': { template: '<select><slot /></select>' },
  'el-option': { props: ['label', 'value'], template: '<option :value="value">{{ label }}</option>' },
  'el-input': { template: '<input />' },
  'el-table-column': { template: '<div />' },
};

const baseDetail = {
  quality_run_id: 'quality-run-1',
  dataset_id: 'dataset-1',
  dataset_code: 'OPTICAL-1',
  dataset_title: '光学数据集',
  output_version: 'output-1',
  quality_sequence: 1,
  rule_set_version: 'rules-v1',
  is_current: true,
  status: 'fail',
  metrics: { checked_grid_count: 10, quality_elapsed_sec: 1, grid_throughput_per_sec: 10 },
};

describe('QualityDetailDrawer', () => {
  it('shows a retryable error instead of the empty hint when the first load fails', async () => {
    const wrapper = mount(QualityDetailDrawer, {
      props: {
        visible: true,
        detail: null,
        error: '质检问题明细加载失败：服务器内部错误（请求 ID：detail-500）',
        errorFilters: { ruleCode: '', errorCode: '', field: '' },
      },
      global: { stubs },
    });

    expect(wrapper.get('[data-testid="quality-detail-error"]').text()).toContain('detail-500');
    expect(wrapper.text()).not.toContain('选择一条质量记录查看详情');
    await wrapper.get('[data-testid="quality-detail-retry"]').trigger('click');
    expect(wrapper.emitted('retry-detail')).toHaveLength(1);
  });

  it('keeps detail content visible beside a section error and wires error filters and filtered export', async () => {
    const errorFilters = { ruleCode: 'asset_readability', errorCode: 'source_object_unreadable', field: 'source_uri' };
    const wrapper = mount(QualityDetailDrawer, {
      props: {
        visible: true,
        detail: baseDetail,
        results: [],
        errors: [{
          quality_error_id: 'error-1', rule_code: 'asset_readability', error_code: 'source_object_unreadable',
          message: 'source object cannot be opened', field: 'source_uri', source_asset_id: 'asset-1',
        }],
        errorTotal: 1,
        errorFilters,
        activeTab: 'errors',
        error: '规则结果加载失败',
      },
      global: { stubs },
    });

    expect(wrapper.get('[data-testid="quality-detail-error"]').text()).toContain('规则结果加载失败');
    expect(wrapper.text()).toContain('光学数据集');
    expect(wrapper.text()).toContain('源数据无法读取');
    expect(wrapper.find('.empty-stub').exists()).toBe(false);
    expect(wrapper.find('input').exists()).toBe(true);

    const exportFiltered = wrapper.get('[data-testid="quality-export-filtered"]');
    await exportFiltered.trigger('click');
    expect(wrapper.emitted('export')[0][0]).toEqual({ format: 'csv', filtered: true });

    const buttons = wrapper.findAll('button');
    await buttons.find((button) => button.text() === '筛选').trigger('click');
    expect(wrapper.emitted('load-errors')).toHaveLength(1);
    await buttons.find((button) => button.text() === '重置').trigger('click');
    expect(errorFilters).toEqual({ ruleCode: '', errorCode: '', field: '' });
    expect(wrapper.emitted('load-errors')).toHaveLength(2);
  });

  it('shows the explicit empty state only when no errors and no error occurred', () => {
    const wrapper = mount(QualityDetailDrawer, {
      props: {
        visible: true,
        detail: baseDetail,
        results: [],
        errors: [],
        errorTotal: 0,
        errorFilters: { ruleCode: '', errorCode: '', field: '' },
        activeTab: 'errors',
      },
      global: { stubs },
    });

    expect(wrapper.find('.empty-stub').text()).toContain('当前筛选条件下没有问题记录');
    expect(wrapper.find('[data-testid="quality-detail-error"]').exists()).toBe(false);
  });
});
