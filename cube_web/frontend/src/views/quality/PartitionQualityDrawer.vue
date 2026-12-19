<script setup>
import { computed, ref, watch } from 'vue';
import { DownloadOutline } from '@vicons/ionicons5';

import DetailDrawer from '@/components/DetailDrawer.vue';
import StatusTag from '@/components/StatusTag.vue';
import { gridDefinition, nativeLevelLabel } from '@/utils/grid';
import { formatShanghaiTime } from '@/utils/time';
import {
  filterActiveQualityRules,
  qualityErrorLabel,
  qualityExecutionErrorLabel,
  qualityRuleLabel,
} from '@/utils/qualityLabels';

const props = defineProps({
  visible: Boolean,
  loading: Boolean,
  submitting: Boolean,
  exporting: Boolean,
  error: { type: String, default: '' },
  detail: { type: Object, default: null },
});
const emit = defineEmits(['close', 'retry-detail', 'cancel-partition', 'retry-failed-partition', 'retry-quality-run', 'export-quality-errors', 'open-quality-detail']);
const cancelConfirmVisible = ref(false);

const treeProps = { children: 'children', label: 'label' };
const title = computed(() => props.detail ? `剖分批次 ${props.detail.partition_run_id}` : '剖分批次质检');
const summary = computed(() => props.detail?.summary || {});
const partitionCompleted = computed(() => String(props.detail?.status || '') === 'completed');
const partitionMethodTimings = computed(() => props.detail?.partition_method_timings || {});
const entityTiming = computed(() => partitionMethodTimings.value.entity || null);
const logicalTiming = computed(() => partitionMethodTimings.value.logical || null);
const sceneKeysById = computed(() => {
  const keys = new Map();
  for (const dataset of props.detail?.datasets || []) {
    for (const scene of dataset?.scenes || []) {
      const sceneId = scene?.scene_id;
      const sceneKey = scene?.scene_key;
      if (sceneId && sceneKey) keys.set(String(sceneId), String(sceneKey));
    }
  }
  return keys;
});
const entitySceneTimings = computed(() => {
  const entries = entityTiming.value?.scene_timings;
  if (!Array.isArray(entries)) return [];
  return entries
    .filter((entry) => entry && typeof entry === 'object')
    .map((entry) => {
      const sceneId = String(entry.scene_id ?? '未知景');
      const sceneKey = String(entry.scene_key || sceneKeysById.value.get(String(entry.scene_id)) || '');
      return {
        scene_id: sceneId,
        label: sceneKey || sceneId,
        elapsed_sec: numericMetric(entry.elapsed_sec),
      };
    });
});
const isPurelyLogicalBatch = computed(() => !entityTiming.value && Boolean(logicalTiming.value));
const entityIsMultiScene = computed(() => {
  const entity = entityTiming.value;
  if (!entity) return false;
  if (entity.batch_scope === 'multi_scene_batch') return true;
  if (Number(entity.scene_count) > 1) return true;
  return entitySceneTimings.value.length > 1;
});
const entityElapsedValue = computed(() => (
  partitionCompleted.value ? numericMetric(entityTiming.value?.elapsed_sec) : null
));
const partitionTimingPendingLabel = computed(() => (
  partitionCompleted.value ? '无计时记录' : '等待剖分完成'
));
const workerWindowTiming = computed(() => {
  if (props.detail?.partition_worker_timing) return props.detail.partition_worker_timing;
  const entity = entityTiming.value;
  if (entity && (entity.worker_elapsed_sec !== undefined || entity.worker_started_at)) {
    return { elapsed_sec: entity.worker_elapsed_sec };
  }
  return null;
});
const workerWindowElapsed = computed(() => (
  partitionCompleted.value ? numericMetric(workerWindowTiming.value?.elapsed_sec) : null
));
const logicalTimingRow = computed(() => {
  const logical = logicalTiming.value;
  if (!logical) return null;
  const workerElapsed = numericMetric(logical.worker_elapsed_sec);
  if (workerElapsed !== null) return { label: '逻辑剖分耗时', elapsed_sec: workerElapsed };
  const elapsed = numericMetric(logical.elapsed_sec);
  if (elapsed !== null) return { label: '逻辑剖分耗时', elapsed_sec: elapsed };
  return { label: '逻辑剖分耗时', elapsed_sec: null };
});
const logicalElapsedValue = computed(() => (
  partitionCompleted.value ? logicalTimingRow.value?.elapsed_sec : null
));
const hasFailedPartition = computed(() => Number(summary.value.partition_failed_count || 0) > 0);
const hasFailedQuality = computed(() => Number(summary.value.quality_failed_count || 0) > 0);
const activePartition = computed(() => ['pending', 'queued', 'running', 'retrying', 'cancel_requested'].includes(props.detail?.status));
watch(
  () => [props.visible, props.detail?.partition_run_id, activePartition.value],
  ([visible, , active]) => {
    if (!visible || !active) cancelConfirmVisible.value = false;
  },
);

function requestCancel() {
  if (props.submitting) return;
  cancelConfirmVisible.value = true;
}

function confirmCancel() {
  if (props.submitting) return;
  cancelConfirmVisible.value = false;
  emit('cancel-partition');
}
const canRetryPartition = computed(() => hasFailedPartition.value || hasFailedQuality.value
  || props.detail?.status === 'cancelled'
  || (props.detail?.attempts || []).some((attempt) => ['failed', 'cancelled', 'manual_required'].includes(attempt?.status)));
const sourceLoadBatchLabels = computed(() => props.detail?.source_load_batch_names?.length
  ? props.detail.source_load_batch_names
  : (props.detail?.source_load_batch_ids || []));
const qualityRuns = computed(() => (props.detail?.datasets || []).flatMap((dataset) =>
  (dataset.quality_runs || []).map((run) => ({
    ...run,
    items: filterActiveQualityRules(run.items || []),
    dataset_id: run.dataset_id || dataset.dataset_id,
    dataset_code: run.dataset_code || dataset.dataset_code,
    dataset_title: run.dataset_title || dataset.dataset_title,
    datasetLabel: dataset.dataset_title || dataset.dataset_code || dataset.dataset_id,
  }))
));

const HISTORY_PAGE_SIZE = 5;
const submissionPage = ref(1);
const attemptPage = ref(1);

function compareHistory(left, right) {
  const leftAttempt = Number(left?.attempt_no);
  const rightAttempt = Number(right?.attempt_no);
  if (Number.isFinite(leftAttempt) && Number.isFinite(rightAttempt) && leftAttempt !== rightAttempt) {
    return rightAttempt - leftAttempt;
  }
  return String(right?.created_at || '').localeCompare(String(left?.created_at || ''));
}

const sortedSubmissions = computed(() => [...(props.detail?.submissions || [])].sort(compareHistory));
const sortedAttempts = computed(() => [...(props.detail?.attempts || [])].sort(compareHistory));
const submissionPageCount = computed(() => Math.max(1, Math.ceil(sortedSubmissions.value.length / HISTORY_PAGE_SIZE)));
const attemptPageCount = computed(() => Math.max(1, Math.ceil(sortedAttempts.value.length / HISTORY_PAGE_SIZE)));
const pagedSubmissions = computed(() => {
  const start = (submissionPage.value - 1) * HISTORY_PAGE_SIZE;
  return sortedSubmissions.value.slice(start, start + HISTORY_PAGE_SIZE);
});
const pagedAttempts = computed(() => {
  const start = (attemptPage.value - 1) * HISTORY_PAGE_SIZE;
  return sortedAttempts.value.slice(start, start + HISTORY_PAGE_SIZE);
});

watch(
  () => [props.detail?.partition_run_id, sortedSubmissions.value.length, sortedAttempts.value.length],
  () => {
    submissionPage.value = 1;
    attemptPage.value = 1;
  },
);

function setSubmissionPage(page) {
  submissionPage.value = Math.min(Math.max(1, page), submissionPageCount.value);
}

function setAttemptPage(page) {
  attemptPage.value = Math.min(Math.max(1, page), attemptPageCount.value);
}


function isActiveQualityRun(run) {
  return ['pending', 'running'].includes(run?.status);
}

function canExportQualityRun(run) {
  return Boolean(run?.quality_run_id) && ['pass', 'warn', 'fail', 'error', 'cancelled'].includes(run?.status);
}

function ruleExecutionErrors(run) {
  if (isActiveQualityRun(run)) return [];
  return (run?.items || []).filter((item) => item.execution_error);
}

function executionError(run) {
  return isActiveQualityRun(run) ? '' : (run?.execution_error || '');
}

function hasQualityLog(run) {
  return Boolean(executionError(run) || ruleExecutionErrors(run).length || (!isActiveQualityRun(run) && run?.error_logs?.length));
}

function qualityLogSeverity(run) {
  if (executionError(run) || ruleExecutionErrors(run).length) return 'failure';
  if (['fail', 'error'].includes(run?.status)) return 'failure';
  if ((run?.items || []).some((item) => ['fail', 'error'].includes(item?.status))) return 'failure';
  return 'warning';
}

function qualityLogTitle(run) {
  return qualityLogSeverity(run) === 'failure' ? '失败日志' : '告警日志';
}

function errorLogLocation(item) {
  const labels = [];
  if (item?.source_asset_id) labels.push(`源数据：${item.source_asset_id}`);
  if (item?.band_code) labels.push(`波段：${item.band_code}`);
  if (item?.field) labels.push(`字段：${item.field}`);
  if (item?.row_number !== null && item?.row_number !== undefined) labels.push(`行号：${item.row_number}`);
  if (item?.output_id || item?.index_id || item?.tile_id) {
    labels.push(`定位：${item.output_id || item.index_id || item.tile_id}`);
  }
  return labels.join(' · ');
}

const CRS_ERROR_CODES = new Set(['crs_metadata_mismatch', 'invalid_crs', 'missing_crs']);

function errorLogContext(item) {
  const context = item?.context;
  if (!context || typeof context !== 'object' || !Object.keys(context).length) return '';
  const crsFinding = CRS_ERROR_CODES.has(String(item?.error_code || ''));
  const contextLabels = {
    reason: '异常类型',
    declared: crsFinding ? '声明坐标系' : '声明值',
    actual: crsFinding ? '实际坐标系' : '实际值',
    observed: crsFinding ? '实际坐标系' : '实际值',
    expected: '期望值',
    band_code: '波段',
  };
  return `具体原因：${Object.entries(context)
    .map(([key, value]) => `${contextLabels[key] || key}：${key === 'reason' ? qualityExecutionErrorLabel(String(value)) : String(value)}`)
    .join('；')}`;
}

function attemptOperationLabel(operation) {
  return {
    auto_run: '自动执行',
    manual_retry: '手动重试',
  }[operation] || operation || '剖分执行';
}

const SUBMISSION_FIELD_LABELS = {
  source_batch_ids: '来源载入批次',
  selection_source: '选择来源',
  worker_container_limit: '容器限制',
};
const SUBMISSION_GRID_LABELS = {
  grid_type: '格网类型',
  requested_grid_level: '格网层级',
  partition_method: '剖分方式',
  cover_mode: '覆盖方式',
  time_granularity: '时间粒度',
  max_cells_per_asset: '单资产格元上限',
  max_observations: '最大观测数',
};
const SUBMISSION_QUALITY_LABELS = {
  pass: '质检通过',
  warn: '质检告警',
  fail: '质检失败',
  error: '质检异常',
  pending: '等待质检',
  running: '质检中',
  cancelled: '质检取消',
};

function submissionGridLabel(dataset) {
  const grid = dataset?.grid || {};
  const name = gridDefinition(grid.grid_type)?.label || grid.grid_type || '格网未定';
  const level = grid.requested_grid_level === null || grid.requested_grid_level === undefined
    ? ''
    : ` · ${nativeLevelLabel(grid.grid_type, grid.requested_grid_level)}`;
  return `${dataset?.dataset_id || '-'} · ${name}${level}`;
}

function submissionParameterLabel(submission) {
  const datasets = submission?.parameters?.datasets || [];
  return datasets.map(submissionGridLabel).join('；') || '参数未记录';
}

function submissionFieldLabel(field, { hideDataset = false } = {}) {
  const path = String(field || '');
  if (SUBMISSION_FIELD_LABELS[path]) return SUBMISSION_FIELD_LABELS[path];
  const match = path.match(/^datasets\.(.+?)\.(.*)$/);
  if (!match) return path;
  const datasetId = match[1].split('|')[0] || '数据集';
  const rest = match[2];
  // A single-dataset record does not need the dataset id in front of every
  // changed field; added/removed datasets keep it because the remaining
  // parameters no longer identify the dataset that changed.
  const prefix = hideDataset && rest ? '' : `${datasetId} `;
  if (rest === 'scene_ids') return `${prefix}景选择`;
  if (rest === 'band_unit_ids') return `${prefix}波段选择`;
  if (rest === 'source_batch_id') return `${prefix}来源批次`;
  if (!rest) return `${prefix}数据选择`;
  const gridField = rest.replace(/^grid\./, '');
  return `${prefix}${SUBMISSION_GRID_LABELS[gridField] || gridField}`;
}

function submissionChangeValue(field, value) {
  if (value === null || value === undefined) return '无';
  if (Array.isArray(value)) return value.length ? value.join('、') : '空';
  if (field === 'worker_container_limit') {
    const limit = Number(value);
    return Number.isFinite(limit) && limit > 0 ? String(limit) : '无限制';
  }
  return String(value);
}

function submissionChangeText(item) {
  const before = item?.before;
  const after = item?.after;
  if (after === null || after === undefined) return `移除（原 ${submissionChangeValue(item?.field, before)}）`;
  if (before === null || before === undefined) return `新增 ${submissionChangeValue(item?.field, after)}`;
  return `${submissionChangeValue(item?.field, before)} → ${submissionChangeValue(item?.field, after)}`;
}

function submissionChangeLabels(submission) {
  const fields = submission?.changes?.fields;
  if (!Array.isArray(fields) || !fields.length) return [];
  const hideDataset = (submission?.parameters?.datasets || []).length <= 1;
  return fields.slice(0, 6).map((item) => (
    `${submissionFieldLabel(item.field, { hideDataset })}：${submissionChangeText(item)}`
  ));
}

function submissionIsIdentical(submission) {
  return submission?.changes?.identical === true;
}

function submissionQualityLabel(submission) {
  const outputs = submission?.outputs || [];
  if (!outputs.length) return '';
  const statuses = [...new Set(outputs.map((item) => SUBMISSION_QUALITY_LABELS[item.quality_status] || item.quality_status).filter(Boolean))];
  const cells = outputs.reduce((total, item) => total + Number(item.grid_cell_count || 0), 0);
  return `${statuses.join(' / ') || '等待质检'}${cells ? ` · ${cells.toLocaleString('zh-CN')} 格元` : ''}`;
}

function attemptErrorLabel(attempt) {
  const detail = partitionFailureDetail(attempt?.error_message);
  const failureReason = partitionFailureDetail(attempt?.failure_reason);
  if (detail && failureReason && detail !== failureReason) {
    return `${detail}；具体原因：${failureReason}`;
  }
  if (detail || failureReason) return detail || failureReason;
  const labels = {
    partition_execution_failed: '一个或多个数据集剖分执行失败',
    grid_limit: '格网覆盖范围过大，请降低格网层级或缩小数据范围',
    source_missing: '源数据不存在或不可访问',
    local_task_failed: '剖分任务执行失败',
  };
  const generic = labels[attempt?.error_type];
  const errorMessage = qualityExecutionErrorLabel(attempt?.error_message);
  const reasonMessage = qualityExecutionErrorLabel(attempt?.failure_reason);
  if (generic && reasonMessage && reasonMessage !== generic) {
    return `${generic}；具体原因：${reasonMessage}`;
  }
  if (generic) return generic;
  if (errorMessage && reasonMessage && errorMessage !== reasonMessage) {
    return `${errorMessage}；具体原因：${reasonMessage}`;
  }
  return errorMessage || reasonMessage || '-';
}

function numericMetric(value) {
  if (value === null || value === undefined || value === '') return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

function formatElapsed(value, pendingLabel = '等待完成') {
  const number = numericMetric(value);
  return number === null ? pendingLabel : `${number.toFixed(3)} 秒`;
}

function formatQualityElapsed(value) {
  const number = numericMetric(value);
  return number === null ? '等待质检完成' : `${number.toFixed(3)} 秒`;
}

function formatCount(value) {
  const number = numericMetric(value);
  return number === null ? '-' : number.toLocaleString('zh-CN');
}

function formatThroughput(value) {
  const number = numericMetric(value);
  return number === null ? '等待质检完成' : `${number.toFixed(2)} 格网/秒`;
}

function partitionFailureDetail(message) {
  const text = String(message || '');
  if (/[\u4e00-\u9fff]/.test(text)) return qualityExecutionErrorLabel(text);
  const limit = text.match(/MAX_(?:CANDIDATE|OUTPUT)_CELLS:\s*limit=(\d+),\s*observed=(\d+)/i);
  if (limit) {
    return `格网覆盖范围过大：候选格网 ${Number(limit[2]).toLocaleString()} 个，超过上限 ${Number(limit[1]).toLocaleString()} 个。请降低格网层级或缩小数据范围。`;
  }
  if (/NoSuchKey|NoSuchObject|NoSuchBucket|source COG.*not found/i.test(text)) return '源数据不存在或不可访问，请等待数据载入后重试。';
  if (/Failed to deserialize exception/i.test(text)) return 'Ray 任务异常，未能读取底层错误；请查看任务日志。';
  return '';
}

const tree = computed(() => (props.detail?.datasets || []).map((dataset) => ({
  key: `dataset:${dataset.dataset_id}`,
  kind: 'dataset',
  label: `${dataset.dataset_code} · ${dataset.dataset_title}`,
  children: (dataset.scenes || []).map((scene) => ({
    key: `scene:${scene.scene_id}`,
    kind: 'scene',
    label: scene.scene_name || scene.scene_id,
    sourceLoadBatchId: scene.source_load_batch_name || scene.source_load_batch_id,
    children: (scene.bands || []).map((band) => ({
      key: `band:${band.band_unit_id}`,
      kind: 'band',
      label: band.band_name ? `${band.band_code} · ${band.band_name}` : band.band_code,
      band,
    })),
  })),
})));
</script>

<template>
  <DetailDrawer :visible="visible" :title="title" :loading="loading" @update:visible="(value) => !value && emit('close')" @closed="emit('close')">
    <div class="drawer-close-row"><el-button link type="primary" @click="emit('close')">关闭</el-button></div>
    <section v-if="error" class="detail-error" role="alert" data-testid="partition-detail-error">
      <p>{{ error }}</p>
      <el-button size="small" data-testid="partition-detail-retry" @click="emit('retry-detail')">重试</el-button>
    </section>
    <template v-if="detail">
      <section class="batch-overview">
        <div><span>来源载入批次</span><strong>{{ sourceLoadBatchLabels.join('、') || '-' }}</strong></div>
        <div><span>数据集 / 景 / 波段</span><strong>{{ detail.summary?.band_count || 0 }} 个波段</strong></div>
        <div><span>剖分状态</span><StatusTag domain="partition" :value="detail.status" size="small" /></div>
      </section>
      <section class="batch-stats">
        <div><span>完成剖分</span><strong>{{ summary.partitioned_count || 0 }}/{{ summary.band_count || 0 }}</strong></div>
        <div><span>质检通过</span><strong>{{ summary.quality_pass_count || 0 }}/{{ summary.band_count || 0 }}</strong></div>
        <div><span>质检失败</span><strong class="failure">{{ summary.quality_failed_count || 0 }}</strong></div>
        <div><span>完成入库</span><strong>{{ summary.ingested_count || 0 }}/{{ summary.band_count || 0 }}</strong></div>
      </section>
      <section class="partition-timing" data-testid="partition-timing">
        <div v-if="!isPurelyLogicalBatch" class="partition-timing-entity" :class="{ 'is-multi': entityIsMultiScene }" data-testid="partition-entity-timing">
          <span>实体剖分耗时</span>
          <template v-if="!partitionCompleted">
            <strong>{{ formatElapsed(null, '等待剖分完成') }}</strong>
          </template>
          <template v-else-if="entityIsMultiScene">
            <div v-if="entitySceneTimings.length" class="partition-scene-timings">
              <div v-for="item in entitySceneTimings" :key="item.scene_id" class="partition-scene-timing" :data-testid="`partition-scene-timing-${item.scene_id}`">
                <span :title="item.scene_id">{{ item.label }}</span>
                <strong>{{ formatElapsed(item.elapsed_sec, '无计时记录') }}</strong>
              </div>
            </div>
            <strong v-else>无分景计时记录</strong>
          </template>
          <strong v-else>{{ formatElapsed(entityElapsedValue, '无计时记录') }}</strong>
        </div>
        <div v-if="workerWindowTiming" data-testid="partition-worker-window-timing">
          <span>Worker 总耗时（含下载与上传）</span>
          <strong>{{ formatElapsed(workerWindowElapsed, partitionTimingPendingLabel) }}</strong>
        </div>
        <div v-if="logicalTimingRow" data-testid="partition-logical-timing">
          <span>{{ logicalTimingRow.label }}</span>
          <strong>{{ formatElapsed(logicalElapsedValue, partitionTimingPendingLabel) }}</strong>
        </div>
      </section>
      <section class="dataset-associations" data-testid="quality-dataset-associations">
        <h3>关联数据集</h3>
        <div v-for="dataset in detail.datasets || []" :key="dataset.dataset_id" class="dataset-association">
          <strong>{{ dataset.dataset_title || dataset.dataset_code || dataset.dataset_id }}</strong>
        </div>
        <span v-if="!(detail.datasets || []).length" class="quality-pending">暂无关联数据集</span>
      </section>
      <div v-if="activePartition || canRetryPartition" class="drawer-actions">
        <el-button v-if="activePartition" data-testid="force-cancel-partition" type="danger" plain :loading="submitting" :disabled="submitting" @click="requestCancel">强制终止剖分</el-button>
        <el-button v-if="canRetryPartition" data-testid="retry-partition" :loading="submitting" @click="emit('retry-failed-partition')">重新提交失败数据剖分</el-button>
      </div>
      <section v-if="qualityRuns.length" class="quality-run-list" data-testid="partition-quality-items">
        <h3>自动质检项</h3>
        <article v-for="run in qualityRuns" :key="run.quality_run_id" class="quality-run-card">
          <header>
            <strong>{{ run.datasetLabel }}</strong><StatusTag domain="quality" :value="run.status" size="small" />
            <el-button v-if="['fail', 'error'].includes(run.status)" link type="primary" :loading="submitting" @click="emit('retry-quality-run', run)">立刻重试</el-button>
            <el-button v-if="canExportQualityRun(run)" :data-testid="`quality-export-content-${run.quality_run_id}`" link type="primary" :icon="DownloadOutline" :loading="exporting" @click="emit('export-quality-errors', run)">导出质检结果</el-button>
            <el-button v-if="!isActiveQualityRun(run) && run.quality_run_id" :data-testid="`quality-view-issues-${run.quality_run_id}`" link type="primary" @click="emit('open-quality-detail', run)">查看问题明细</el-button>
          </header>
          <div v-if="run.items?.length" class="quality-item-list">
            <div v-for="item in run.items" :key="item.rule_code" class="quality-item-row">
              <span>{{ qualityRuleLabel(item.rule_code) }}</span>
              <StatusTag domain="quality" :value="item.status" size="small" />
              <small>{{ item.finding_count ? `${item.finding_count} 项发现` : '未发现问题' }}</small>
            </div>
          </div>
          <small v-else class="quality-pending">{{ run.results_complete ? '暂无规则结果' : '质检项执行中，结果生成后自动显示' }}</small>
          <section v-if="run.metrics" class="quality-throughput" :data-testid="`quality-throughput-${run.quality_run_id}`">
            <div><span>检查格网</span><strong>{{ formatCount(run.metrics.checked_grid_count) }}</strong></div>
            <div><span>质检耗时</span><strong>{{ formatQualityElapsed(run.metrics.quality_elapsed_sec) }}</strong></div>
            <div><span>吞吐</span><strong>{{ formatThroughput(run.metrics.grid_throughput_per_sec) }}</strong></div>
          </section>
          <section v-if="hasQualityLog(run)" class="quality-log" :class="`quality-log-${qualityLogSeverity(run)}`" :data-testid="`quality-failure-log-${run.quality_run_id}`">
            <strong>{{ qualityLogTitle(run) }}</strong>
            <p v-if="executionError(run)">{{ qualityExecutionErrorLabel(executionError(run)) }}</p>
            <p v-for="item in ruleExecutionErrors(run)" :key="`${item.rule_code}:${item.execution_error}`">{{ qualityRuleLabel(item.rule_code) }}：{{ qualityExecutionErrorLabel(item.execution_error) }}</p>
            <p v-for="item in run.error_logs || []" :key="`${item.quality_error_id || item.error_code}:${item.message}`"><span>{{ qualityErrorLabel(item.error_code) }}</span>：{{ qualityExecutionErrorLabel(item.message) }}<small v-if="errorLogLocation(item)">{{ errorLogLocation(item) }}</small><small v-if="errorLogContext(item)">{{ errorLogContext(item) }}</small></p>
          </section>
        </article>
      </section>
      <el-tree class="partition-quality-tree" :data="tree" :props="treeProps" node-key="key" :expand-on-click-node="false">
        <template #default="{ data }">
          <div class="quality-node" :class="`quality-node-${data.kind}`">
            <template v-if="data.kind !== 'band'">
              <strong>{{ data.label }}</strong>
              <small v-if="data.sourceLoadBatchId">来源 {{ data.sourceLoadBatchId }}</small>
            </template>
            <template v-else>
              <span class="band-name">{{ data.label }}</span>
              <StatusTag domain="partition" :value="data.band.partition_status" size="small" />
              <StatusTag domain="quality" :value="data.band.quality_status" size="small" />
              <StatusTag domain="ingest" :value="data.band.ingest_status" size="small" />
            </template>
          </div>
        </template>
      </el-tree>
      <details class="attempt-history" data-testid="partition-submissions">
        <summary>剖分提交历史 <span>{{ sortedSubmissions.length }} 次</span></summary>
        <div v-for="submission in pagedSubmissions" :key="submission.submission_id" class="submission-row" :data-testid="`partition-submission-${submission.attempt_no}`">
          <span>#{{ submission.attempt_no }} · {{ submission.requested_by || 'system' }}</span>
          <StatusTag domain="partition" :value="submission.status" size="small" />
          <small>{{ formatShanghaiTime(submission.created_at) }} · {{ submissionParameterLabel(submission) }}</small>
          <small v-if="submissionChangeLabels(submission).length" class="submission-changes" :data-testid="`partition-submission-changes-${submission.attempt_no}`">参数差异：{{ submissionChangeLabels(submission).join('；') }}</small>
          <small v-else-if="submissionIsIdentical(submission)" class="submission-changes">参数与上次相同</small>
          <small v-if="submissionQualityLabel(submission)" class="submission-quality">{{ submissionQualityLabel(submission) }}</small>
        </div>
        <span v-if="!sortedSubmissions.length" class="quality-pending">暂无提交记录</span>
        <div v-if="submissionPageCount > 1" class="history-pagination" data-testid="submission-pagination">
          <button type="button" data-testid="submission-prev" :disabled="submissionPage <= 1" @click="setSubmissionPage(submissionPage - 1)">上一页</button>
          <span>{{ submissionPage }} / {{ submissionPageCount }}</span>
          <button type="button" data-testid="submission-next" :disabled="submissionPage >= submissionPageCount" @click="setSubmissionPage(submissionPage + 1)">下一页</button>
        </div>
      </details>
      <details class="attempt-history">
        <summary>剖分执行历史 <span>{{ sortedAttempts.length }} 次</span></summary>
        <div v-for="attempt in pagedAttempts" :key="attempt.task_id" class="attempt-row" :data-testid="`partition-attempt-${attempt.attempt_no}`">
          <span>#{{ attempt.attempt_no }} · {{ attemptOperationLabel(attempt.operation) }}</span>
          <StatusTag domain="partition" :value="attempt.status" size="small" />
          <small>{{ attemptErrorLabel(attempt) }}</small>
        </div>
        <span v-if="!sortedAttempts.length" class="quality-pending">暂无执行记录</span>
        <div v-if="attemptPageCount > 1" class="history-pagination" data-testid="attempt-pagination">
          <button type="button" data-testid="attempt-prev" :disabled="attemptPage <= 1" @click="setAttemptPage(attemptPage - 1)">上一页</button>
          <span>{{ attemptPage }} / {{ attemptPageCount }}</span>
          <button type="button" data-testid="attempt-next" :disabled="attemptPage >= attemptPageCount" @click="setAttemptPage(attemptPage + 1)">下一页</button>
        </div>
      </details>
    </template>
    <el-dialog v-if="cancelConfirmVisible" v-model="cancelConfirmVisible" title="强制终止剖分？" width="min(440px, 92vw)" append-to-body>
      <p class="confirm-copy">将请求取消当前剖分任务，执行中的任务可能稍后才停止。本批次未完成的输出不会发布，取消提交后不能撤销。</p>
      <template #footer>
        <el-button @click="cancelConfirmVisible = false">暂不终止</el-button>
        <el-button type="danger" data-testid="force-cancel-confirm-button" :loading="submitting" :disabled="submitting" @click="confirmCancel">强制终止</el-button>
      </template>
    </el-dialog>
  </DetailDrawer>
</template>

<style scoped>
.drawer-close-row { display: flex; justify-content: flex-end; margin-bottom: 8px; }
.detail-error { display: flex; align-items: center; justify-content: space-between; gap: 10px; margin-bottom: 12px; border: 1px solid #f3c4be; border-left: 3px solid #c24d45; background: #fef3f2; padding: 10px 12px; color: #8a2c24; }
.detail-error p { margin: 0; line-height: 1.6; overflow-wrap: anywhere; }
.confirm-copy { margin: 0; color: #475467; line-height: 1.7; }
.batch-overview, .batch-stats { display: grid; gap: 8px; margin-bottom: 12px; }
.batch-overview { grid-template-columns: 2fr 1fr 1fr; }
.batch-stats { grid-template-columns: repeat(4, minmax(0, 1fr)); }
.batch-overview > div, .batch-stats > div { border: 1px solid #dfe4ec; background: #fafbfd; padding: 9px 10px; min-width: 0; }
.batch-overview span, .batch-stats span { display: block; color: #667085; font-size: 12px; margin-bottom: 3px; }
.batch-overview strong { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.batch-stats strong { color: #1f5f8b; }
.batch-stats .failure { color: #a53b32; }
.partition-timing, .quality-throughput { display: grid; gap: 8px; margin: 0 0 14px; }
.partition-timing { grid-template-columns: repeat(2, minmax(0, 1fr)); }
.quality-throughput { grid-template-columns: repeat(3, minmax(0, 1fr)); }
.partition-timing > div, .quality-throughput > div { border: 1px solid #dfe4ec; background: #fafbfd; padding: 9px 10px; min-width: 0; }
.partition-timing span, .quality-throughput span { display: block; color: #667085; font-size: 12px; margin-bottom: 3px; }
.partition-timing strong, .quality-throughput strong { display: block; color: #1f5f8b; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.partition-timing-entity.is-multi { grid-column: 1 / -1; }
.partition-scene-timings { display: grid; gap: 4px; margin-top: 4px; }
.partition-scene-timing { display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: 8px; align-items: center; }
.partition-scene-timing span { margin: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.partition-scene-timing strong { text-align: right; }
.dataset-associations { margin-bottom: 14px; border: 1px solid #dfe4ec; background: #fafbfd; padding: 10px; }
.dataset-associations h3 { margin: 0 0 8px; color: #344054; font-size: 14px; }
.dataset-association { display: grid; grid-template-columns: minmax(0, 1fr); gap: 8px; padding: 6px 0; border-top: 1px solid #edf0f4; }
.dataset-association:first-of-type { border-top: 0; }
.dataset-association strong { color: #1f3b57; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.drawer-actions { display: flex; gap: 8px; margin: 12px 0; }
.quality-run-list { display: grid; gap: 8px; margin: 14px 0; }
.quality-run-list h3 { margin: 0; color: #344054; font-size: 14px; }
.quality-run-card { border: 1px solid #dfe4ec; background: #fafbfd; padding: 9px 10px; }
.quality-run-card header, .quality-item-row { display: flex; align-items: center; gap: 8px; min-width: 0; }
.quality-run-card header { flex-wrap: wrap; }
.quality-run-card header > strong { flex: 1 1 140px; min-width: 0; overflow: hidden; color: #1f3b57; text-overflow: ellipsis; white-space: nowrap; }
.quality-run-card header > span, .quality-item-row small, .quality-pending { color: #667085; font-size: 12px; }
.quality-item-list { display: grid; gap: 5px; margin-top: 8px; }
.quality-item-row > span { flex: 1; min-width: 0; }
.quality-item-row small { min-width: 82px; text-align: right; }
.quality-log { display: grid; gap: 4px; margin-top: 9px; border-left: 3px solid #c24d45; background: #fff7f6; padding: 8px 10px; color: #7f2d28; }
.quality-log > strong { color: #9b2c2c; }
.quality-log-warning { border-left-color: #e6a23c; background: #fdf6ec; color: #7a5312; }
.quality-log-warning > strong { color: #b88230; }
.quality-log > small { color: #667085; overflow-wrap: anywhere; }
.quality-log p { margin: 0; overflow-wrap: anywhere; }
.quality-log p span { font-weight: 600; }
.partition-quality-tree { border: 1px solid #dfe4ec; padding: 8px; max-height: 560px; overflow: auto; }
.attempt-history { margin-top: 12px; border: 1px solid #dfe4ec; padding: 8px 10px; }
.submission-row { display: grid; grid-template-columns: minmax(140px, 1fr) auto minmax(200px, 2fr); gap: 8px; align-items: center; padding: 8px 0; border-top: 1px solid #edf0f4; }
.submission-row:first-of-type { margin-top: 7px; }
.submission-row small { color: #667085; overflow-wrap: anywhere; }
.submission-row .submission-quality { color: #277a52; }
.submission-changes { grid-column: 3; color: #a06a1b; }
.attempt-history summary { color: #344054; cursor: pointer; font-weight: 600; }
.attempt-history summary span { color: #667085; font-size: 12px; font-weight: 400; }
.attempt-row { display: grid; grid-template-columns: minmax(120px, 1fr) auto minmax(160px, 2fr); gap: 8px; align-items: center; padding: 8px 0; border-top: 1px solid #edf0f4; }
.attempt-row:first-of-type { margin-top: 7px; }
.attempt-row small { color: #667085; overflow-wrap: anywhere; }
.history-pagination { display: flex; align-items: center; justify-content: flex-end; gap: 8px; margin-top: 9px; }
.history-pagination button { border: 1px solid #dfe4ec; background: #fff; color: #1f5f8b; padding: 3px 9px; border-radius: 4px; cursor: pointer; font-size: 12px; }
.history-pagination button:disabled { color: #98a2b3; cursor: not-allowed; background: #f8fafc; }
.history-pagination span { color: #667085; font-size: 12px; }
.quality-node { display: flex; align-items: center; gap: 7px; min-height: 28px; min-width: 0; }
.quality-node > strong { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.quality-node small { color: #667085; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.quality-node-dataset > strong { color: #1f3b57; }
.quality-node-scene > strong { color: #344054; }
.band-name { min-width: 150px; max-width: 320px; overflow: hidden; color: #315a7a; text-overflow: ellipsis; white-space: nowrap; }
@media (max-width: 680px) { .batch-overview, .batch-stats, .quality-throughput { grid-template-columns: 1fr 1fr; } .partition-timing { grid-template-columns: 1fr; } .batch-overview > div:first-child { grid-column: 1 / -1; } .dataset-association { grid-template-columns: 1fr; gap: 3px; } }
</style>
