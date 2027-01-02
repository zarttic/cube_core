<script setup>
import { ref, watch } from 'vue';

import { requestGet } from '@/api/client';
import { qualityExecutionErrorLabel } from '@/utils/qualityLabels';

const props = defineProps({
  modelValue: { type: Boolean, default: false },
  datasetId: { type: String, default: '' },
  outputVersion: { type: String, default: '' },
});
const emit = defineEmits(['update:modelValue']);

const loading = ref(false);
const error = ref('');
const data = ref(null);
const filters = ref({ output_version: '', month: '', satellite: '' });
const page = ref(1);
const pageSize = ref(20);
const total = ref(0);
let generation = 0;

function formatCarbonXco2(value) {
  const number = Number(value);
  return Number.isFinite(number) ? number.toFixed(8) : '-';
}

function formatCarbonDelta(value) {
  const number = Number(value);
  return Number.isFinite(number) ? number.toExponential(3) : '-';
}

function formatCarbonWeight(value) {
  const number = Number(value);
  return Number.isFinite(number) ? number.toFixed(1) : '-';
}

function carbonAggregateErrorLabel(err) {
  const text = String(err?.message || err || '').trim();
  if (text && /[一-龥]/.test(text)) return text;
  return qualityExecutionErrorLabel(err) || text || '加载碳卫星月度聚合失败。';
}

async function loadCarbonAggregates() {
  const datasetId = props.datasetId;
  if (!datasetId || !props.modelValue) return;
  const current = ++generation;
  loading.value = true;
  error.value = '';
  try {
    const query = new URLSearchParams({ dataset_id: datasetId });
    if (filters.value.output_version) query.set('output_version', filters.value.output_version);
    if (filters.value.month) query.set('month', filters.value.month);
    if (filters.value.satellite) query.set('satellite', filters.value.satellite);
    query.set('page', String(page.value));
    query.set('page_size', String(pageSize.value));
    const response = await requestGet(`/v1/partition/carbon/monthly-aggregates?${query.toString()}`);
    if (current !== generation || !props.modelValue) return;
    data.value = response;
    const selected = response.selected || {};
    filters.value = {
      output_version: selected.output_version || '',
      month: selected.month || '',
      satellite: selected.satellite || '',
    };
    const paging = response.pagination || {};
    total.value = Number(paging.total ?? (response.rows || []).length) || 0;
    if (paging.page !== undefined && paging.page !== null) page.value = Number(paging.page) || 1;
  } catch (err) {
    if (current !== generation || !props.modelValue) return;
    error.value = carbonAggregateErrorLabel(err);
    data.value = null;
  } finally {
    if (current === generation) loading.value = false;
  }
}

function onVersionChange() {
  filters.value = { ...filters.value, month: '', satellite: '' };
  page.value = 1;
  loadCarbonAggregates();
}

function onMonthChange() {
  page.value = 1;
  loadCarbonAggregates();
}

function onSatelliteChange() {
  page.value = 1;
  loadCarbonAggregates();
}

function onPageChange(nextPage) {
  page.value = Math.max(1, Number(nextPage) || 1);
  loadCarbonAggregates();
}

function onPageSizeChange(nextSize) {
  pageSize.value = Math.max(1, Number(nextSize) || 20);
  page.value = 1;
  loadCarbonAggregates();
}

watch(
  () => [props.modelValue, props.datasetId, props.outputVersion],
  ([visible]) => {
    if (!visible) {
      generation += 1;
      return;
    }
    generation += 1;
    page.value = 1;
    filters.value = { output_version: props.outputVersion || '', month: '', satellite: '' };
    data.value = null;
    error.value = '';
    loadCarbonAggregates();
  },
  { immediate: true },
);
</script>

<template>
  <el-dialog
    :model-value="modelValue"
    title="碳卫星月度聚合核对"
    width="min(1180px, 95vw)"
    append-to-body
    destroy-on-close
    data-testid="carbon-aggregate-dialog"
    @update:model-value="(value) => emit('update:modelValue', value)"
  >
    <div v-if="error" style="margin-bottom: 12px;">
      <el-alert :title="error" type="error" :closable="false" />
    </div>
    <div v-if="data">
      <div style="display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 10px;">
        <span>数据集：{{ data.dataset.dataset_title }}</span>
        <el-select
          v-model="filters.output_version"
          style="width: 330px;"
          placeholder="剖分批次"
          data-testid="carbon-aggregate-version-select"
          @change="onVersionChange"
        >
          <el-option
            v-for="version in data.output_versions"
            :key="version.output_version"
            :label="`${version.batch_id || version.output_version} · ${version.grid_type} · 层级 ${version.grid_level}`"
            :value="version.output_version"
          />
        </el-select>
        <el-select
          v-model="filters.month"
          style="width: 130px;"
          placeholder="月份"
          data-testid="carbon-aggregate-month-select"
          @change="onMonthChange"
        >
          <el-option v-for="month in data.months" :key="month" :label="month" :value="month" />
        </el-select>
        <el-select
          v-model="filters.satellite"
          style="width: 130px;"
          placeholder="卫星"
          data-testid="carbon-aggregate-satellite-select"
          @change="onSatelliteChange"
        >
          <el-option v-for="satellite in data.satellites" :key="satellite" :label="satellite" :value="satellite" />
        </el-select>
      </div>
      <div
        data-testid="carbon-aggregate-summary"
        style="display: flex; flex-wrap: wrap; gap: 16px; margin-bottom: 10px; padding: 8px 12px; background: #f7f9fc; border-radius: 4px;"
      >
        <span>格网：{{ data.selected.grid_type_label }} · 层级 {{ data.selected.grid_level }}</span>
        <span>有效观测：{{ data.summary.valid_count }}</span>
        <span>缺测值：{{ data.summary.missing_count }}</span>
        <span>权重：{{ formatCarbonWeight(data.summary.weight) }}</span>
        <span>聚合 XCO₂：{{ formatCarbonXco2(data.summary.aggregate_xco2) }}</span>
        <span>参考值：{{ formatCarbonXco2(data.summary.reference_xco2) }}</span>
        <span>偏差：{{ formatCarbonDelta(data.summary.delta) }}</span>
        <span>
          一致格网：{{ data.summary.consistent_cell_count }}/{{ data.summary.cell_count }}
          <el-tag
            v-if="data.summary.inconsistent_cell_count"
            type="danger"
            size="small"
          >{{ data.summary.inconsistent_cell_count }} 个不一致</el-tag>
          <el-tag v-else type="success" size="small">一致</el-tag>
        </span>
      </div>
      <el-table :data="data.rows" size="small" border height="360" empty-text="当前条件下没有可核对的 XCO₂ 月度聚合结果">
        <el-table-column prop="satellite" label="卫星" width="80" />
        <el-table-column prop="month" label="月份" width="80" />
        <el-table-column label="格网" width="120">
          <template #default="scope">{{ data.selected.grid_type_label }} · 层级 {{ scope.row.grid_level }}</template>
        </el-table-column>
        <el-table-column prop="space_code" label="格网编码" width="100" />
        <el-table-column prop="valid_count" label="有效观测" width="85" />
        <el-table-column prop="missing_count" label="缺测值" width="75" />
        <el-table-column label="权重" width="85">
          <template #default="scope">{{ formatCarbonWeight(scope.row.weight) }}</template>
        </el-table-column>
        <el-table-column label="聚合 XCO₂" width="125">
          <template #default="scope">{{ formatCarbonXco2(scope.row.aggregate_xco2) }}</template>
        </el-table-column>
        <el-table-column label="参考值" width="125">
          <template #default="scope">{{ formatCarbonXco2(scope.row.reference_xco2) }}</template>
        </el-table-column>
        <el-table-column label="偏差" width="105">
          <template #default="scope">{{ formatCarbonDelta(scope.row.delta) }}</template>
        </el-table-column>
        <el-table-column label="一致性" width="85">
          <template #default="scope">
            <el-tag :type="scope.row.consistent === false ? 'danger' : 'success'" size="small">
              {{ scope.row.consistent === false ? '不一致' : '一致' }}
            </el-tag>
          </template>
        </el-table-column>
      </el-table>
      <div style="display: flex; justify-content: flex-end; margin-top: 10px;">
        <el-pagination
          :current-page="page"
          :page-size="pageSize"
          :page-sizes="[10, 20, 50, 100]"
          :total="total"
          layout="total, sizes, prev, pager, next"
          background
          small
          data-testid="carbon-aggregate-pagination"
          @current-change="onPageChange"
          @size-change="onPageSizeChange"
        />
      </div>
      <p style="margin-top: 8px; color: #606266; font-size: 12px;">
        {{ data.weight_policy }} 偏差容差 {{ data.summary.tolerance }}。聚合取自剖分索引保留的源记录 XCO₂、观测时间和位置属性；有效观测数与缺测值之和等于索引数。
      </p>
    </div>
    <el-empty v-else :description="loading ? '加载中...' : '暂无聚合结果'" />
  </el-dialog>
</template>
