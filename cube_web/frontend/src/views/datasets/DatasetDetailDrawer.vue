<script setup>
import { computed, onBeforeUnmount, reactive, ref, watch } from 'vue';
import { ElMessageBox } from 'element-plus';
import { LockClosedOutline, LockOpenOutline } from '@vicons/ionicons5';

import AppTable from '@/components/AppTable.vue';
import DetailDrawer from '@/components/DetailDrawer.vue';
import StatusTag from '@/components/StatusTag.vue';
import QualityDetailDrawer from '@/views/quality/QualityDetailDrawer.vue';
import { requestGet } from '@/api/client';
import { normalizePageResponse, pageQuery } from '@/api/pagination';
import { bandDisplayLabel, dataUnitTypeLabel } from '@/utils/bands';
import { formatApiErrorText } from '@/utils/errorHandler';
import { derivedPartitionMethod, gridDefinition, nativeLevelLabel, recommendedGridLevel } from '@/utils/grid';
import { qualityExecutionErrorLabel } from '@/utils/qualityLabels';
import { formatShanghaiRange, formatShanghaiTime } from '@/utils/time';

const props = defineProps({
  testId: { type: String, default: '' }, visible: Boolean, datasetId: { type: String, default: '' },
  detail: { type: Object, default: () => ({}) }, loading: Boolean, actionLoading: Boolean,
  pendingGridDeletes: { type: Object, default: () => ({}) },
  hiddenRoles: { type: Array, default: () => [] }, roleRestrictionsLoading: Boolean,
  writeEnabled: { type: Boolean, default: true },
  saveMetadata: { type: Function, default: null }, reloadDetail: { type: Function, default: null },
  activeTab: { type: String, default: 'overview' }, tabPages: { type: Object, default: () => ({}) },
});
const emit = defineEmits([
  'close', 'tab-change', 'tab-page-change', 'tab-page-size-change',
  'reassign-scene', 'retry-band-ingest', 'queue-partition',
  'update-role-restrictions', 'delete-band-grid', 'delete-dataset',
]);

const tabs = [
  ['overview', '概览'], ['scenes', '数据'],
  ['outputs', '剖分记录'], ['tiles', '瓦片'],
  ['ingest-records', '入库记录'], ['quality', '质检'], ['provenance', '来源追踪'],
];
const title = computed(() => props.detail?.overview?.dataset_code || props.datasetId || '数据集详情');
const gridTypes = [
  { value: 'geohash', label: '经纬度格网' },
  { value: 'mgrs', label: '平面格网' },
  { value: 'isea4h', label: '六边形格网' },
];
function latestGridStatus(band, gridType) {
  return (band?.grid_statuses || []).filter((item) => item.grid_type === gridType)
    .sort((left, right) => Number(right.grid_level) - Number(left.grid_level))[0] || null;
}
function gridDeleteKey(band, gridType) {
  return `${props.datasetId}::${band?.band_unit_id || ''}::${gridType}`;
}
function gridDeletePending(band, gridType) {
  return Boolean(props.pendingGridDeletes[gridDeleteKey(band, gridType)]);
}
function effectiveGridStatus(band, gridType) {
  const status = latestGridStatus(band, gridType);
  if (!gridDeletePending(band, gridType)) return status;
  return { ...(status || {}), deletion_status: 'running' };
}
function gridStatusLabel(status) {
  if (!status) return '未剖分';
  if (status.deletion_status === 'running') return '删除中';
  if (status.ingest_status === 'completed') return '已入库';
  if (status.quality_status === 'pass' || status.quality_status === 'warn') return '质检通过';
  if (status.quality_status === 'fail' || status.quality_status === 'error') return '质检未通过';
  if (status.partition_status === 'completed') return '已剖分';
  if (status.partition_status === 'failed') return '剖分失败';
  return status.partition_status === 'running' ? '剖分中' : '未剖分';
}
function gridStatusClass(status) {
  if (status?.deletion_status === 'running') return 'is-progress';
  if (status?.ingest_status === 'completed') return 'is-ingested';
  if (!status || ['pending', 'queued', 'cancelled'].includes(status.partition_status)) return 'is-empty';
  if (status.partition_status === 'failed' || ['fail', 'error'].includes(status.quality_status)) return 'is-error';
  return 'is-progress';
}
function canDeleteGrid(status) {
  return Boolean(status)
    && status.deletion_status !== 'running'
    && !['running', 'queued'].includes(status.partition_status)
    && status.quality_status !== 'running'
    && !['running', 'queued'].includes(status.ingest_status);
}
async function confirmDeleteGrid(band, gridType) {
  const status = effectiveGridStatus(band, gridType);
  if (!band?.band_unit_id || !canDeleteGrid(status)) return;
  try {
    await ElMessageBox.confirm(
      `确认删除波段“${bandDisplayLabel(band)}”的${gridTypes.find((item) => item.value === gridType)?.label || gridType}成果？`,
      '删除格网',
      { confirmButtonText: '删除', cancelButtonText: '取消', type: 'warning' },
    );
  } catch {
    return;
  }
  emit('delete-band-grid', { band_unit_id: band.band_unit_id, grid_type: gridType });
}
function gridWorkflowSummary(bands, gridType) {
  const list = bands || [];
  const statuses = list.map((band) => latestGridStatus(band, gridType)).filter(Boolean);
  return {
    total: list.length,
    partition: statuses.filter((status) => status.partition_status === 'completed').length,
    quality: statuses.filter((status) => ['pass', 'warn'].includes(status.quality_status)).length,
    ingest: statuses.filter((status) => status.ingest_status === 'completed').length,
  };
}
function datasetGridSummary(gridType) {
  const summary = props.detail?.overview?.grid_summary?.[gridType];
  if (!summary) return gridWorkflowSummary(datasetBands(), gridType);
  return {
    total: Number(summary.total || 0),
    partition: Number(summary.partition || 0),
    quality: Number(summary.quality || 0),
    ingest: Number(summary.ingest || 0),
  };
}
function datasetBands() { return collection('scenes').flatMap((scene) => scene.bands || []); }
function recommendedLevel(gridType = repartitionGridType.value) {
  return recommendedGridLevel(props.detail?.overview?.resolution_m, gridType);
}
function levelOptions(gridType) {
  const definition = gridDefinition(gridType);
  return definition ? Array.from({ length: definition.maxLevel - definition.minLevel + 1 }, (_, index) => definition.minLevel + index) : [];
}
function gridCompleted(band, gridType = repartitionGridType.value) {
  if (gridDeletePending(band, gridType)) return true;
  return (band?.grid_statuses || []).some(
    (status) => status.grid_type === gridType && ['completed', 'running', 'queued'].includes(status.partition_status)
  );
}
function selectableBands(scene = null) {
  const bands = scene ? (scene.bands || []) : datasetBands();
  return bands.filter((band) => band.band_unit_id && !gridCompleted(band));
}
function selectionState(bands) {
  const ids = bands.map((band) => band.band_unit_id);
  const selected = ids.filter((id) => selectedPartitionBandIds.value.includes(id)).length;
  return { checked: ids.length > 0 && selected === ids.length, indeterminate: selected > 0 && selected < ids.length };
}
function togglePartitionBands(bands, checked) {
  const next = new Set(selectedPartitionBandIds.value);
  bands.forEach((band) => checked ? next.add(band.band_unit_id) : next.delete(band.band_unit_id));
  selectedPartitionBandIds.value = [...next];
}
function openQueueConfirm() {
  if (!selectedPartitionBandIds.value.length) return;
  if (!draftName.value) draftName.value = defaultDraftName();
  queueConfirmDialog.value = true;
}
function defaultDraftName() {
  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
  }).formatToParts(new Date()).reduce((result, part) => ({ ...result, [part.type]: part.value }), {});
  const dataset = props.detail?.overview?.dataset_code || props.detail?.overview?.dataset_id || '数据集';
  return `${dataset}-剖分批次-${parts.year}${parts.month}${parts.day}${parts.hour}${parts.minute}${parts.second}`;
}
function queuePartition() {
  const selected = new Set(selectedPartitionBandIds.value);
  const scenes = collection('scenes').filter((scene) => (scene.bands || []).some((band) => selected.has(band.band_unit_id)));
  emit('queue-partition', {
    dataset_id: props.detail?.overview?.dataset_id,
    dataset_code: props.detail?.overview?.dataset_code,
    dataset_title: props.detail?.overview?.dataset_title,
    data_type: props.detail?.overview?.data_type,
    product_type: props.detail?.overview?.product_type,
    selection_source: 'dataset',
    grid_config_locked: true,
    draft_name: draftName.value.trim(),
    scenes,
    band_unit_ids: [...selected],
    partition: {
      grid_type: repartitionGridType.value,
      requested_grid_level: Number(repartitionGridLevel.value),
      partition_method: derivedPartitionMethod(repartitionGridType.value),
      cover_mode: 'intersect', time_granularity: 'day', max_cells_per_asset: 0,
    },
  });
  queueConfirmDialog.value = false;
}
function changeRepartitionGrid(gridType) {
  if (repartitionGridLocked.value) return;
  repartitionGridType.value = gridType;
  repartitionGridLevel.value = recommendedLevel(gridType);
  repartitionGridLevelLocked.value = true;
  const selectable = new Set(selectableBands().map((band) => band.band_unit_id));
  selectedPartitionBandIds.value = selectedPartitionBandIds.value.filter((bandUnitId) => selectable.has(bandUnitId));
}
function lockRecommendedLevel() {
  repartitionGridLevel.value = recommendedLevel();
  repartitionGridLevelLocked.value = true;
}
const editing = ref(false);
const metadataForm = reactive({ dataset_title: '', description: '', keywords: '' });
const metadataError = ref('');
const metadataConflict = ref(false);
const metadataSaving = ref(false);
const reassignDialog = ref(false);
const reassignForm = reactive({ scene_id: '', target_dataset_id: '', reason: '' });
const queueConfirmDialog = ref(false);
const draftName = ref('');
const collapsedScenes = ref(new Set());
const selectedPartitionBandIds = ref([]);
const repartitionGridType = ref('geohash');
const repartitionGridLevel = ref(5);
const repartitionGridLevelLocked = ref(true);
// 碳卫星只能使用六边形格网（与剖分页一致），选择器不可改。
const repartitionGridLocked = computed(() => props.detail?.overview?.data_type === 'carbon');
const repartitionGridOptions = computed(() => (
  repartitionGridLocked.value ? gridTypes.filter((grid) => grid.value === 'isea4h') : gridTypes
));
const linkedQualityRunId = ref('');

const qualityDetailVisible = ref(false);
const qualityDetailLoading = ref(false);
const qualityDetailError = ref('');
const qualityDetail = ref(null);
const qualityDetailTab = ref('results');
const qualityResults = ref([]);
const qualityResultsPage = reactive({ page: 1, pageSize: 20, total: 0 });
const qualityErrors = ref([]);
const qualityErrorPage = ref(1);
const qualityErrorPageSize = ref(20);
const qualityErrorTotal = ref(0);
const qualityErrorFilters = reactive({ ruleCode: '', errorCode: '', field: '' });
let qualityDetailGeneration = 0;

const visibleRoleSelection = ref([]);
const accessRoles = ['NORMAL', 'ADVANCED', 'SCIENTIST'];
const allRolesSelected = computed(() => accessRoles.every((role) => visibleRoleSelection.value.includes(role)));
const rolesPartiallySelected = computed(() => visibleRoleSelection.value.length > 0 && !allRolesSelected.value);

function resetLocalState() {
  editing.value = false;
  metadataError.value = '';
  metadataConflict.value = false;
  reassignDialog.value = false;
  queueConfirmDialog.value = false;
  draftName.value = '';
  Object.assign(reassignForm, { scene_id: '', target_dataset_id: '', reason: '' });
  collapsedScenes.value = new Set((props.detail?.scenes?.items || []).map((scene) => String(scene.scene_id)));
  selectedPartitionBandIds.value = [];
  repartitionGridType.value = repartitionGridLocked.value ? 'isea4h' : 'geohash';
  repartitionGridLevel.value = recommendedLevel();
  repartitionGridLevelLocked.value = true;
  linkedQualityRunId.value = '';
  visibleRoleSelection.value = accessRoles.filter((role) => !props.hiddenRoles.includes(role));
  fillMetadataForm();
}

watch(() => [props.datasetId, props.detail?.overview, props.detail?.scenes, props.hiddenRoles], resetLocalState, { immediate: true });

function collection(tab) { return props.detail?.[tab]?.items || []; }
function page(tab) { return props.tabPages?.[tab] || { page: 1, pageSize: 20, total: 0 }; }
function outputDetails(row) {
  return row?.details && typeof row.details === 'object' ? row.details : {};
}
function outputTargetLabel(row) {
  return row?.source_kind === 'partition_output'
    ? '数据集整体结果'
    : (row?.scene_key || '单景数据');
}
function outputTargetMeta(row) {
  return row?.source_kind === 'partition_output' ? '整批结果汇总' : '单景剖分';
}
function outputGridLabel(row) {
  const details = outputDetails(row);
  const gridType = details.grid_type;
  if (!gridType) return '格网信息缺失';
  const level = details.grid_level ?? details.requested_grid_level;
  const method = { logical: '逻辑剖分', entity: '实体剖分' }[details.partition_method] || '';
  return [
    gridDefinition(gridType)?.label || gridType,
    level === undefined || level === null ? '' : nativeLevelLabel(gridType, level),
    method,
  ].filter(Boolean).join(' · ');
}
function outputCountsLabel(row) {
  const details = outputDetails(row);
  const counts = details.counts && typeof details.counts === 'object' ? details.counts : null;
  if (counts) {
    const parts = [];
    if (counts.tiles !== undefined) parts.push(`${counts.tiles} 个瓦片`);
    if (counts.grid_cells !== undefined) parts.push(`${counts.grid_cells} 个格元`);
    if (counts.indexes !== undefined) parts.push(`${counts.indexes} 条索引`);
    if (parts.length) return parts.join(' · ');
  }
  if (Array.isArray(details.band_unit_ids) && details.band_unit_ids.length) {
    return `${details.band_unit_ids.length} 个波段`;
  }
  return '暂无产出';
}
function outputTimeLabel(row) {
  const created = formatShanghaiTime(row?.created_at);
  const updated = formatShanghaiTime(row?.updated_at);
  if (!updated || updated === created) return `开始：${created || '-'}`;
  return `开始：${created || '-'}\n更新：${updated}`;
}
function tileBandLabel(row) {
  return bandDisplayLabel({
    band_code: row?.band_code,
    band_name: row?.band_name,
    unit: row?.band_unit,
  });
}
function tileGridLabel(row) {
  const grid = gridDefinition(row?.grid_type)?.label || row?.grid_type || '未知格网';
  const level = nativeLevelLabel(row?.grid_type, row?.grid_level);
  return [grid, level, row?.space_code ? `格元 ${row.space_code}` : ''].filter(Boolean).join(' · ');
}
function formatTimeBucket(value) {
  const text = String(value || '').trim();
  if (!text) return '—';
  const daily = text.match(/^(\d{4})(\d{2})(\d{2})(?:-(\d+))?$/);
  if (daily) {
    const [, year, month, day, suffix] = daily;
    return suffix ? `${year}-${month}-${day} · 第 ${Number(suffix)} 条观测` : `${year}-${month}-${day}`;
  }
  const monthly = text.match(/^(\d{4})(\d{2})(?:-(\d+))?$/);
  if (monthly) {
    const [, year, month, suffix] = monthly;
    return suffix ? `${year}-${month} · 第 ${Number(suffix)} 条观测` : `${year}-${month}`;
  }
  const yearly = text.match(/^(\d{4})(?:-(\d+))?$/);
  if (yearly) {
    const [, year, suffix] = yearly;
    return suffix ? `${year} 年 · 第 ${Number(suffix)} 条观测` : `${year} 年`;
  }
  return text;
}
function tileFileName(uri) {
  const text = String(uri || '').trim();
  if (!text) return '未记录文件';
  const name = text.split('?')[0].split('#')[0].split('/').pop() || text;
  try { return decodeURIComponent(name); } catch { return name; }
}
function ingestTargetLabel(row) {
  return row?.scene_key || (row?.scene_id ? '单景数据' : '数据集');
}
function ingestBandLabel(row) {
  const bands = Array.isArray(row?.bands) ? row.bands : [];
  if (bands.length) return bands.map((band) => bandDisplayLabel(band)).join('、');
  const count = Array.isArray(row?.band_unit_ids) ? row.band_unit_ids.length : 0;
  return count ? `${count} 个波段` : '未指定波段';
}
function ingestAttemptLabel(row) {
  const attempts = Number(row?.attempt_count || 0);
  if (!attempts) return '尚未执行';
  const retried = Math.max(0, attempts - 1);
  return retried ? `共尝试 ${attempts} 次 · 重试 ${retried} 次` : '首次入库';
}
function ingestRequesterLabel(value) {
  const text = String(value || '').trim();
  return !text || text === 'system' ? '系统' : text;
}
function qualityTriggerLabel(row) {
  const trigger = row?.trigger === 'manual' ? '手动质检' : '自动质检';
  const requester = String(row?.requested_by || '').trim();
  const actor = !requester || requester.startsWith('system') ? '系统' : requester;
  return `${trigger} · ${actor}`;
}
function qualityResultSummary(row) {
  if (row?.last_error) return `执行出错：${row.last_error}`;
  const status = String(row?.status || '');
  if (['pending', 'queued', 'running'].includes(status)) return '正在检查数据';
  if (row?.result_complete === false) return '结果尚未完整';
  const errors = Number(row?.error_count || 0);
  const warnings = Number(row?.warning_count || 0);
  if (!errors && !warnings) return '未发现问题';
  return [errors ? `${errors} 个错误` : '', warnings ? `${warnings} 个警告` : ''].filter(Boolean).join(' · ');
}
function qualityTimeLabel(row) {
  const start = formatShanghaiTime(row?.started_at || row?.created_at);
  const end = formatShanghaiTime(row?.completed_at);
  if (!end) return `开始：${start || '-'}`;
  return `开始：${start || '-'}\n完成：${end}`;
}

function qualityRecordId(row) {
  if (row?.quality_run_id) return String(row.quality_run_id);
  const provenance = row?.provenance;
  return provenance && typeof provenance === 'object' && provenance.quality_run_id
    ? String(provenance.quality_run_id)
    : '';
}

function openQualityRecord(qualityRunId) {
  if (!qualityRunId) return;
  linkedQualityRunId.value = String(qualityRunId);
  emit('tab-change', 'quality');
}

function isLinkedQualityRecord(row) {
  return linkedQualityRunId.value !== '' && qualityRecordId(row) === linkedQualityRunId.value;
}

function qualityDetailStatusActive(row) {
  return ['pending', 'queued', 'running'].includes(String(row?.status || ''));
}

async function loadQualityResults(generation = qualityDetailGeneration) {
  const qualityRunId = qualityDetail.value?.quality_run_id;
  if (!qualityRunId) return;
  try {
    const response = await requestGet(`/v1/quality/records/${encodeURIComponent(qualityRunId)}/results?${pageQuery({
      page: qualityResultsPage.page,
      page_size: qualityResultsPage.pageSize,
    })}`);
    if (generation !== qualityDetailGeneration) return;
    const page = normalizePageResponse(response, qualityResultsPage.page, qualityResultsPage.pageSize);
    qualityResults.value = page.items;
    Object.assign(qualityResultsPage, { page: page.page, pageSize: page.pageSize, total: page.total });
  } catch (requestError) {
    if (generation !== qualityDetailGeneration) return;
    qualityDetailError.value = qualityExecutionErrorLabel(requestError) || '质检规则结果加载失败';
  }
}

async function loadQualityErrors(generation = qualityDetailGeneration) {
  const qualityRunId = qualityDetail.value?.quality_run_id;
  if (!qualityRunId) return;
  try {
    const response = await requestGet(`/v1/quality/records/${encodeURIComponent(qualityRunId)}/errors?${pageQuery({
      rule_code: qualityErrorFilters.ruleCode.trim(),
      error_code: qualityErrorFilters.errorCode.trim(),
      field: qualityErrorFilters.field.trim(),
      page: qualityErrorPage.value,
      page_size: qualityErrorPageSize.value,
    })}`);
    if (generation !== qualityDetailGeneration) return;
    const page = normalizePageResponse(response, qualityErrorPage.value, qualityErrorPageSize.value);
    qualityErrors.value = page.items;
    qualityErrorPage.value = page.page;
    qualityErrorPageSize.value = page.pageSize;
    qualityErrorTotal.value = page.total;
  } catch (requestError) {
    if (generation !== qualityDetailGeneration) return;
    qualityDetailError.value = qualityExecutionErrorLabel(requestError) || '质检问题明细加载失败';
  }
}

async function loadQualityDetail(qualityRunId) {
  if (!qualityRunId) return;
  const generation = ++qualityDetailGeneration;
  qualityDetailLoading.value = true;
  qualityDetailError.value = '';
  qualityDetail.value = null;
  qualityResults.value = [];
  qualityErrors.value = [];
  qualityErrorTotal.value = 0;
  try {
    const response = await requestGet(`/v1/quality/records/${encodeURIComponent(qualityRunId)}`);
    if (generation !== qualityDetailGeneration) return;
    qualityDetail.value = response;
    qualityDetailTab.value = 'results';
    await Promise.all([loadQualityResults(generation), loadQualityErrors(generation)]);
  } catch (requestError) {
    if (generation !== qualityDetailGeneration) return;
    qualityDetailError.value = qualityExecutionErrorLabel(requestError) || '质检详情加载失败';
  } finally {
    if (generation === qualityDetailGeneration) qualityDetailLoading.value = false;
  }
}

function openQualityDetailRecord(row) {
  const qualityRunId = qualityRecordId(row);
  if (!qualityRunId) return;
  linkedQualityRunId.value = qualityRunId;
  qualityDetailVisible.value = true;
  loadQualityDetail(qualityRunId);
}

function retryQualityDetail() {
  const qualityRunId = qualityDetail.value?.quality_run_id || linkedQualityRunId.value;
  loadQualityDetail(qualityRunId);
}

function closeQualityDetail() {
  qualityDetailGeneration += 1;
  qualityDetailVisible.value = false;
  qualityDetailLoading.value = false;
  qualityDetailError.value = '';
  qualityDetail.value = null;
  qualityResults.value = [];
  qualityErrors.value = [];
  qualityErrorTotal.value = 0;
}

async function changeQualityDetailTab(tab) {
  qualityDetailTab.value = tab;
  const generation = qualityDetailGeneration;
  if (tab === 'results') await loadQualityResults(generation);
  else await loadQualityErrors(generation);
}

async function applyQualityErrorFilters() {
  qualityErrorPage.value = 1;
  await loadQualityErrors();
}

async function changeQualityErrorPage(page) {
  qualityErrorPage.value = page;
  await loadQualityErrors();
}

async function changeQualityErrorPageSize(pageSize) {
  qualityErrorPageSize.value = pageSize;
  qualityErrorPage.value = 1;
  await loadQualityErrors();
}

watch(() => props.visible, (visible) => {
  if (!visible) closeQualityDetail();
});
onBeforeUnmount(() => {
  qualityDetailGeneration += 1;
});

function provenanceTypeLabel(type) {
  return {
    load_batch: '数据载入',
    partition_run: '剖分处理',
    ingest_run: '数据入库',
    scene_reassignment: '数据归属调整',
    dataset_audit: '数据集维护',
  }[type] || type || '-';
}

function provenanceSubject(row) {
  return row?.scene_id ? `景数据：${row.scene_id}` : '数据集';
}

function provenanceRecordLabel(row) {
  const labels = {
    load_batch: '载入批次',
    partition_run: '剖分批次',
    ingest_run: '入库批次',
    scene_reassignment: '归属调整记录',
    dataset_audit: '数据集维护记录',
  };
  return `${labels[row?.relation_type] || '处理记录'}：${row?.relation_id || '-'}`;
}

function provenanceDetails(row) {
  if (row?.error_message) return `错误信息：${row.error_message}`;
  const details = row?.provenance || row?.grid_config || row?.attributes || {};
  if (row?.relation_type === 'ingest_run') {
    const items = [];
    if (details.source_load_batch_ids?.length) items.push(`来源载入批次：${details.source_load_batch_ids.join('、')}`);
    if (details.quality_run_id) items.push(`质检记录：${details.quality_run_id}`);
    if (details.band_unit_ids?.length) items.push(`数据单元：${details.band_unit_ids.join('、')}`);
    return items.join('；') || '入库信息已记录';
  }
  if (row?.relation_type === 'partition_run') {
    const grid = gridDefinition(details.grid_type)?.label || details.grid_type;
    const level = details.requested_grid_level ?? details.grid_level;
    return grid ? `格网类型：${grid}${level !== undefined ? `；格网层级：${level}` : ''}` : '剖分信息已记录';
  }
  if (row?.relation_type === 'load_batch') return details.source_uri ? `源文件：${details.source_uri}` : '载入信息已记录';
  if (row?.relation_type === 'scene_reassignment') return details.reason ? `调整原因：${details.reason}` : '归属调整信息已记录';
  if (row?.relation_type === 'dataset_audit') return '数据集维护信息已记录';
  return '无补充信息';
}

function publicationTargets(row) {
  const targets = Array.isArray(row?.targets) ? row.targets : [];
  if (!targets.length) return '全部数据单元';
  const labels = targets.map((target) => `${target.source_asset_id || '-'} / ${target.band_code || '-'}`);
  return `${targets.length} 个波段：${labels.slice(0, 3).join('、')}${labels.length > 3 ? ` 等 ${labels.length} 个` : ''}`;
}

function fillMetadataForm() {
  const overview = props.detail?.overview || {};
  Object.assign(metadataForm, {
    dataset_title: overview.dataset_title || '',
    description: overview.description || '',
    keywords: Array.isArray(overview.keywords) ? overview.keywords.join(', ') : overview.keywords || '',
  });
}

function openMetadataEditor() {
  fillMetadataForm();
  metadataError.value = '';
  metadataConflict.value = false;
  editing.value = true;
}

function cancelMetadataEdit() {
  editing.value = false;
  metadataError.value = '';
  metadataConflict.value = false;
}

async function submitMetadata() {
  if (metadataSaving.value || typeof props.saveMetadata !== 'function') return;
  const overview = props.detail?.overview || {};
  const payload = {
    ...metadataForm,
    keywords: metadataForm.keywords.split(',').map((item) => item.trim()).filter(Boolean),
  };
  if (overview.updated_at) payload.expected_updated_at = overview.updated_at;
  metadataSaving.value = true;
  metadataError.value = '';
  metadataConflict.value = false;
  try {
    await props.saveMetadata(payload);
    editing.value = false;
  } catch (error) {
    metadataConflict.value = error?.status === 409 && error?.code === 'dataset_metadata_conflict';
    metadataError.value = error?.status === 403
      ? '当前账号没有修改数据集元数据的权限'
      : formatApiErrorText(error, '元数据保存失败');
  } finally {
    metadataSaving.value = false;
  }
}

async function reloadLatestMetadata() {
  if (metadataSaving.value || typeof props.reloadDetail !== 'function') return;
  metadataSaving.value = true;
  try {
    await props.reloadDetail();
    editing.value = false;
    metadataError.value = '';
    metadataConflict.value = false;
  } catch (error) {
    metadataError.value = formatApiErrorText(error, '载入最新内容失败');
  } finally {
    metadataSaving.value = false;
  }
}

async function confirmDeleteDataset() {
  const datasetName = props.detail?.overview?.dataset_title || props.detail?.overview?.dataset_code || props.datasetId;
  try {
    await ElMessageBox.confirm(
      `确认删除数据集“${datasetName}”？该操作会同时删除其剖分成果、质检/入库记录及对应载入批次，且不可恢复。`,
      '删除数据集',
      { confirmButtonText: '确认删除', cancelButtonText: '取消', type: 'warning' },
    );
  } catch {
    return;
  }
  emit('delete-dataset');
}

function saveRoleRestrictions() {
  emit('update-role-restrictions', accessRoles.filter((role) => !visibleRoleSelection.value.includes(role)));
}

function setAllVisibleRoles(checked) {
  visibleRoleSelection.value = checked ? [...accessRoles] : [];
}

function openReassign(row) {
  Object.assign(reassignForm, { scene_id: row.scene_id, target_dataset_id: '', reason: '' });
  reassignDialog.value = true;
}

function confirmReassign() {
  if (!reassignForm.scene_id || !reassignForm.target_dataset_id || !reassignForm.reason.trim()) return;
  emit('reassign-scene', { ...reassignForm });
  reassignDialog.value = false;
}

function toggleScene(sceneId) {
  const next = new Set(collapsedScenes.value);
  const key = String(sceneId);
  if (next.has(key)) next.delete(key); else next.add(key);
  collapsedScenes.value = next;
}

function sceneCollapsed(sceneId) {
  return collapsedScenes.value.has(String(sceneId));
}

</script>

<template>
  <DetailDrawer :visible="visible" :test-id="testId" :title="title" :loading="loading" size="min(860px, 100vw)" @update:visible="(value) => !value && emit('close')" @closed="emit('close')">
    <div class="drawer-actions">
      <el-button data-testid="dataset-detail-close" link type="primary" @click="emit('close')">关闭</el-button>
    </div>
    <el-tabs :model-value="activeTab" @tab-change="emit('tab-change', $event)">
      <el-tab-pane v-for="[key, label] in tabs" :key="key" :name="key">
        <template #label><span :data-testid="`dataset-detail-tab-${key}`">{{ label }}</span></template>
      <template v-if="key === 'overview'">
          <template v-if="detail?.overview">
            <div v-if="writeEnabled" class="section-actions">
              <el-button link type="primary" :disabled="actionLoading || metadataSaving" @click="editing ? cancelMetadataEdit() : openMetadataEditor()">{{ editing ? '取消编辑' : '编辑元数据' }}</el-button>
              <el-button data-testid="delete-dataset" link type="danger" :disabled="metadataSaving" :loading="actionLoading" @click="confirmDeleteDataset">删除数据集</el-button>
            </div>
            <el-form v-if="editing" label-width="92px" class="metadata-form">
              <el-form-item label="名称"><el-input v-model="metadataForm.dataset_title" /></el-form-item>
              <el-form-item label="描述"><el-input v-model="metadataForm.description" type="textarea" :rows="3" /></el-form-item>
              <el-form-item label="关键词"><el-input v-model="metadataForm.keywords" placeholder="多个关键词使用逗号分隔" /></el-form-item>
              <el-alert v-if="metadataError" data-testid="metadata-error" class="metadata-error" type="error" :title="metadataError" :closable="false" show-icon />
              <el-form-item>
                <el-button type="primary" data-testid="metadata-save" :loading="metadataSaving || actionLoading" :disabled="metadataSaving || actionLoading" @click="submitMetadata">保存</el-button>
                <el-button v-if="metadataConflict" data-testid="metadata-reload" link type="primary" :disabled="metadataSaving || actionLoading" @click="reloadLatestMetadata">载入最新内容</el-button>
              </el-form-item>
            </el-form>
            <el-descriptions v-else :column="2" border>
              <el-descriptions-item label="数据集 ID">{{ detail.overview.dataset_id }}</el-descriptions-item>
              <el-descriptions-item label="名称">{{ detail.overview.dataset_title || '-' }}</el-descriptions-item>
              <el-descriptions-item label="景数量">{{ detail.overview.scene_count ?? 0 }}</el-descriptions-item>
              <el-descriptions-item label="时间范围">{{ formatShanghaiRange(detail.overview.time_start, detail.overview.time_end) }}</el-descriptions-item>
              <el-descriptions-item v-if="false" label="空间范围" :span="2">{{ detail.overview.bbox || '-' }}</el-descriptions-item>
              <el-descriptions-item label="描述" :span="2">{{ detail.overview.description || '-' }}</el-descriptions-item>
            </el-descriptions>
            <section v-if="writeEnabled" class="dataset-access-control">
              <h3>数据访问权限</h3>
              <el-checkbox :model-value="allRolesSelected" :indeterminate="rolesPartiallySelected" :disabled="roleRestrictionsLoading || actionLoading" @change="setAllVisibleRoles">全部角色</el-checkbox>
              <el-checkbox-group v-model="visibleRoleSelection" :disabled="roleRestrictionsLoading || actionLoading">
                <el-checkbox label="NORMAL">普通用户</el-checkbox>
                <el-checkbox label="ADVANCED">高级用户</el-checkbox>
                <el-checkbox label="SCIENTIST">科学家团队</el-checkbox>
              </el-checkbox-group>
              <el-button type="primary" size="small" :loading="actionLoading || roleRestrictionsLoading" @click="saveRoleRestrictions">保存</el-button>
            </section>
          </template>
          <el-empty v-else description="正在加载数据集概览" />
        </template>
        <template v-else-if="key === 'scenes'">
          <div v-if="writeEnabled" class="repartition-toolbar">
            <div class="repartition-heading"><strong>重新剖分</strong><span>选择尚未完成当前格网的数据单元，加入新的剖分批次</span></div>
            <div class="repartition-controls" aria-label="剖分格网设置">
              <label><span>格网</span><el-select :model-value="repartitionGridType" size="small" :disabled="repartitionGridLocked" data-testid="repartition-grid-type" @update:model-value="changeRepartitionGrid"><el-option v-for="grid in repartitionGridOptions" :key="grid.value" :label="grid.label" :value="grid.value" /></el-select></label>
              <label><span>层级</span><div class="level-control"><el-select v-model="repartitionGridLevel" size="small" :disabled="repartitionGridLevelLocked"><el-option v-for="level in levelOptions(repartitionGridType)" :key="level" :label="nativeLevelLabel(repartitionGridType, level)" :value="level" /></el-select><el-tooltip v-if="repartitionGridLevelLocked" content="解锁格网层级" placement="top"><el-button :icon="LockOpenOutline" aria-label="解锁格网层级" @click="repartitionGridLevelLocked = false" /></el-tooltip><el-tooltip v-else content="恢复推荐层级" placement="top"><el-button :icon="LockClosedOutline" aria-label="恢复推荐层级" @click="lockRecommendedLevel" /></el-tooltip></div></label>
            </div>
            <div class="repartition-actions">
              <div class="selection-action"><el-checkbox :model-value="selectionState(selectableBands()).checked" :indeterminate="selectionState(selectableBands()).indeterminate" :disabled="!selectableBands().length" @change="(value) => togglePartitionBands(selectableBands(), value)">全选当前页</el-checkbox></div>
              <el-button class="batch-action" type="primary" size="small" :disabled="!selectedPartitionBandIds.length" @click="openQueueConfirm">加入剖分批次</el-button>
            </div>
          </div>
          <div class="dataset-grid-summary" aria-label="数据集格网处理状态" data-testid="dataset-workflow-summary">
            <section v-for="grid in gridTypes" :key="grid.value" class="grid-summary-row" :class="`grid-${grid.value}`" :data-testid="`dataset-grid-summary-${grid.value}`">
              <strong><i />{{ grid.label }}</strong>
              <div><span>剖分 <b>{{ datasetGridSummary(grid.value).partition }}/{{ datasetGridSummary(grid.value).total }}</b></span><span>质检 <b>{{ datasetGridSummary(grid.value).quality }}/{{ datasetGridSummary(grid.value).total }}</b></span><span>入库 <b>{{ datasetGridSummary(grid.value).ingest }}/{{ datasetGridSummary(grid.value).total }}</b></span></div>
            </section>
          </div>
          <div class="dataset-scene-hierarchy" data-testid="dataset-scene-hierarchy">
            <section v-for="scene in collection('scenes')" :key="scene.scene_id" class="dataset-scene-group" :data-testid="`managed-scene-${scene.scene_id}`">
              <header class="scene-toggle" :aria-expanded="!sceneCollapsed(scene.scene_id)" @click="toggleScene(scene.scene_id)">
                <div><span class="data-level-label">数据</span><strong>{{ scene.scene_key || scene.scene_id }}</strong><span>{{ scene.scene_id }} · {{ formatShanghaiTime(scene.acquisition_time) }}</span></div>
                <div class="scene-header-meta"><StatusTag domain="scene" :value="scene.status" size="small" /><span>{{ scene.bands?.length || 0 }} 个数据单元</span><div class="scene-grid-summary"><span v-for="grid in gridTypes" :key="grid.value" :class="`grid-${grid.value}`"><i />{{ grid.label }} · 剖 {{ gridWorkflowSummary(scene.bands, grid.value).partition }}/{{ gridWorkflowSummary(scene.bands, grid.value).total }} · 质 {{ gridWorkflowSummary(scene.bands, grid.value).quality }}/{{ gridWorkflowSummary(scene.bands, grid.value).total }} · 入 {{ gridWorkflowSummary(scene.bands, grid.value).ingest }}/{{ gridWorkflowSummary(scene.bands, grid.value).total }}</span></div><el-checkbox v-if="writeEnabled" :model-value="selectionState(selectableBands(scene)).checked" :indeterminate="selectionState(selectableBands(scene)).indeterminate" :disabled="!selectableBands(scene).length" @click.stop @change="(value) => togglePartitionBands(selectableBands(scene), value)">全选该景</el-checkbox><el-button v-if="writeEnabled" link type="primary" @click.stop="openReassign(scene)">修正归属</el-button><span class="scene-toggle-mark">{{ sceneCollapsed(scene.scene_id) ? '展开' : '收起' }}</span></div>
              </header>
              <div v-if="!sceneCollapsed(scene.scene_id) && scene.bands?.length" class="managed-band-list">
                <div v-for="band in scene.bands" :key="band.band_unit_id || `${band.asset_id}-${band.band_code}`" class="managed-band-row" :data-testid="band.band_unit_id ? `managed-band-${band.band_unit_id}` : undefined">
                  <div class="managed-band-identity"><el-checkbox v-if="writeEnabled" :model-value="selectedPartitionBandIds.includes(band.band_unit_id)" :disabled="!band.band_unit_id || gridCompleted(band)" @click.stop @change="(value) => togglePartitionBands([band], value)" /><strong>{{ bandDisplayLabel(band) }}</strong><span>{{ band.band_unit_id || '-' }}</span><div class="band-grid-tags"><div v-for="grid in gridTypes" :key="grid.value" class="band-grid-status" :class="[`grid-${grid.value}`, gridStatusClass(effectiveGridStatus(band, grid.value))]"><span>{{ grid.label }} · {{ gridStatusLabel(effectiveGridStatus(band, grid.value)) }}</span><el-button v-if="writeEnabled && effectiveGridStatus(band, grid.value)" :data-testid="`delete-grid-${band.band_unit_id}-${grid.value}`" link type="danger" size="small" :disabled="!canDeleteGrid(effectiveGridStatus(band, grid.value))" @click.stop="confirmDeleteGrid(band, grid.value)">删除</el-button></div></div></div>
                  <span>{{ dataUnitTypeLabel(detail?.overview?.data_type) }}</span>
                  <span>{{ band.band_type || '-' }}</span>
                  <span>{{ band.asset_id || '-' }}</span>
                </div>
              </div>
              <div v-else-if="!sceneCollapsed(scene.scene_id)" class="managed-band-empty">该数据未登记可用波段</div>
            </section>
            <el-empty v-if="!collection('scenes').length" description="暂无景数据" />
          </div>
          <div v-if="page('scenes').total > page('scenes').pageSize" class="hierarchy-pagination">
            <el-pagination
              :current-page="page('scenes').page"
              :page-size="page('scenes').pageSize"
              :total="page('scenes').total"
              layout="total, prev, pager, next"
              @current-change="(value) => emit('tab-page-change', { tab: 'scenes', page: value })"
            />
          </div>
        </template>
        <template v-else-if="key === 'outputs'">
          <AppTable :data="collection(key)" :page="page(key).page" :page-size="page(key).pageSize" :total="page(key).total" @current-change="(value) => emit('tab-page-change', { tab: key, page: value })" @size-change="(value) => emit('tab-page-size-change', { tab: key, pageSize: value })">
            <el-table-column label="剖分对象" min-width="180">
              <template #default="{ row }">
                <div class="detail-cell" :title="`输出版本：${row.output_version || '-'}；剖分批次：${row.partition_run_id || '-'}`">
                  <strong>{{ outputTargetLabel(row) }}</strong>
                  <span>{{ outputTargetMeta(row) }}</span>
                </div>
              </template>
            </el-table-column>
            <el-table-column label="格网设置" min-width="200"><template #default="{ row }">{{ outputGridLabel(row) }}</template></el-table-column>
            <el-table-column label="产出" min-width="210"><template #default="{ row }">{{ outputCountsLabel(row) }}</template></el-table-column>
            <el-table-column label="状态" width="110"><template #default="{ row }"><StatusTag domain="partition" :value="row.status" size="small" /></template></el-table-column>
            <el-table-column label="时间" min-width="190"><template #default="{ row }"><div class="time-cell"><span v-for="line in outputTimeLabel(row).split('\n')" :key="line">{{ line }}</span></div></template></el-table-column>
          </AppTable>
        </template>
        <template v-else-if="key === 'tiles'">
          <AppTable :data="collection(key)" :page="page(key).page" :page-size="page(key).pageSize" :total="page(key).total" @current-change="(value) => emit('tab-page-change', { tab: key, page: value })" @size-change="(value) => emit('tab-page-size-change', { tab: key, pageSize: value })">
            <el-table-column label="波段" min-width="120">
              <template #default="{ row }"><div class="detail-cell" :title="`来源数据：${row.source_asset_id || '-'}`"><strong>{{ tileBandLabel(row) }}</strong><span>{{ dataUnitTypeLabel(detail?.overview?.data_type) }}</span></div></template>
            </el-table-column>
            <el-table-column label="格网位置" min-width="170">
              <template #default="{ row }"><span :title="`时空编码：${row.st_code || '-'}`">{{ tileGridLabel(row) }}</span></template>
            </el-table-column>
            <el-table-column label="时间" min-width="140">
              <template #default="{ row }"><span :title="row.time_bucket || ''">{{ formatTimeBucket(row.time_bucket) }}</span></template>
            </el-table-column>
            <el-table-column label="瓦片文件" min-width="180">
              <template #default="{ row }"><span class="cell-file" :title="row.tile_uri || ''">{{ tileFileName(row.tile_uri) }}</span></template>
            </el-table-column>
            <el-table-column label="状态" min-width="130">
              <template #default="{ row }">
                <div class="tag-stack">
                  <StatusTag domain="tile" :value="row.status" size="small" />
                  <StatusTag v-if="row.quality_status" domain="quality" :value="row.quality_status" size="small" />
                  <StatusTag v-if="row.publication_status" domain="publication" :value="row.publication_status" size="small" />
                  <el-button v-if="qualityRecordId(row)" link type="primary" size="small" @click.stop="openQualityRecord(qualityRecordId(row))">查看质检</el-button>
                </div>
              </template>
            </el-table-column>
            <el-table-column label="创建时间" min-width="160"><template #default="{ row }">{{ formatShanghaiTime(row.created_at) }}</template></el-table-column>
          </AppTable>
        </template>
        <template v-else-if="key === 'ingest-records'">
          <AppTable :data="collection(key)" :page="page(key).page" :page-size="page(key).pageSize" :total="page(key).total" @current-change="(value) => emit('tab-page-change', { tab: key, page: value })" @size-change="(value) => emit('tab-page-size-change', { tab: key, pageSize: value })">
            <el-table-column label="入库内容" min-width="200">
              <template #default="{ row }">
                <div class="detail-cell" :title="`入库任务：${row.ingest_run_id || '-'}；输出版本：${row.output_version || '-'}`">
                  <strong>{{ ingestTargetLabel(row) }}</strong>
                  <span>{{ ingestBandLabel(row) }}</span>
                </div>
              </template>
            </el-table-column>
            <el-table-column label="状态" min-width="140">
              <template #default="{ row }"><div class="tag-stack"><StatusTag domain="ingest" :value="row.status" size="small" /><span class="cell-muted">{{ ingestAttemptLabel(row) }}</span></div></template>
            </el-table-column>
            <el-table-column label="错误信息" min-width="200">
              <template #default="{ row }"><span v-if="row.error_message" class="cell-error" :title="row.error_message">{{ row.error_message }}</span><span v-else class="cell-muted">无</span></template>
            </el-table-column>
            <el-table-column label="质检" min-width="100">
              <template #default="{ row }"><el-button v-if="qualityRecordId(row)" link type="primary" @click.stop="openQualityRecord(qualityRecordId(row))">查看质检</el-button><span v-else class="cell-muted">未关联</span></template>
            </el-table-column>
            <el-table-column label="提交人与时间" min-width="170">
              <template #default="{ row }">
                <div class="time-cell"><span>{{ ingestRequesterLabel(row.requested_by) }}</span><span>{{ formatShanghaiTime(row.updated_at || row.created_at) }}</span></div>
              </template>
            </el-table-column>
            <el-table-column v-if="writeEnabled" label="操作" width="80" fixed="right">
              <template #default="{ row }">
                <el-button v-if="row.status === 'failed' && row.band_unit_ids?.length === 1" link type="primary" @click="emit('retry-band-ingest', row.band_unit_ids[0])">重试</el-button>
              </template>
            </el-table-column>
          </AppTable>
        </template>
        <template v-else-if="key === 'quality'">
          <div class="quality-records-table">
            <AppTable :data="collection(key)" :page="page(key).page" :page-size="page(key).pageSize" :total="page(key).total" row-key="quality_run_id" @current-change="(value) => emit('tab-page-change', { tab: key, page: value })" @size-change="(value) => emit('tab-page-size-change', { tab: key, pageSize: value })" @row-click="openQualityDetailRecord">
              <el-table-column label="质检方式" min-width="190">
                <template #default="{ row }">
                  <div class="detail-cell" :title="`质检记录：${row.quality_run_id || '-'}；输出版本：${row.output_version || '-'}`">
                    <strong :class="{ 'linked-quality-record': isLinkedQualityRecord(row) }">{{ qualityTriggerLabel(row) }}</strong>
                    <span v-if="qualityDetailStatusActive(row)">正在检查数据</span>
                    <span v-else>{{ row.result_complete === false ? '结果尚未完整' : '检查已完成' }}</span>
                    <el-tag v-if="isLinkedQualityRecord(row)" type="success" effect="plain" size="small">关联记录</el-tag>
                  </div>
                </template>
              </el-table-column>
              <el-table-column label="状态" width="110"><template #default="{ row }"><StatusTag domain="quality" :value="row.status" size="small" /></template></el-table-column>
              <el-table-column label="检查结果" min-width="220"><template #default="{ row }"><span :class="{ 'cell-error': row.last_error }">{{ qualityResultSummary(row) }}</span></template></el-table-column>
              <el-table-column label="时间" min-width="190"><template #default="{ row }"><div class="time-cell"><span v-for="line in qualityTimeLabel(row).split('\n')" :key="line">{{ line }}</span></div></template></el-table-column>
              <el-table-column label="操作" width="100" fixed="right"><template #default="{ row }"><el-button link type="primary" @click.stop="openQualityDetailRecord(row)">查看详情</el-button></template></el-table-column>
            </AppTable>
          </div>
        </template>
        <template v-else>
          <AppTable :data="collection(key)" :page="page(key).page" :page-size="page(key).pageSize" :total="page(key).total" row-key="scene_id" @current-change="(value) => emit('tab-page-change', { tab: key, page: value })" @size-change="(value) => emit('tab-page-size-change', { tab: key, pageSize: value })">
            <el-table-column label="数据对象" min-width="185"><template #default="{ row }">{{ provenanceSubject(row) }}</template></el-table-column>
            <el-table-column v-if="key === 'provenance'" label="处理环节" width="130"><template #default="{ row }">{{ provenanceTypeLabel(row.relation_type) }}</template></el-table-column>
            <el-table-column v-if="key === 'provenance'" label="处理记录" min-width="260" show-overflow-tooltip><template #default="{ row }">{{ provenanceRecordLabel(row) }}</template></el-table-column>
            <el-table-column label="状态" min-width="110"><template #default="{ row }"><StatusTag v-if="row.status" domain="ingest" :value="row.status" size="small" /><span v-else>-</span></template></el-table-column>
            <el-table-column v-if="key === 'provenance'" label="关联信息" min-width="200" show-overflow-tooltip><template #default="{ row }">{{ provenanceDetails(row) }}</template></el-table-column>
            <el-table-column label="创建时间" min-width="170"><template #default="{ row }">{{ formatShanghaiTime(row.created_at) }}</template></el-table-column>
          </AppTable>
        </template>
      </el-tab-pane>
    </el-tabs>

    <QualityDetailDrawer
      v-if="qualityDetailVisible"
      test-id="dataset-quality-detail"
      :visible="qualityDetailVisible"
      :show-actions="false"
      :loading="qualityDetailLoading"
      :detail="qualityDetail"
      :results="qualityResults"
      :results-page="qualityResultsPage"
      :errors="qualityErrors"
      :error-page="qualityErrorPage"
      :error-page-size="qualityErrorPageSize"
      :error-total="qualityErrorTotal"
      :error-filters="qualityErrorFilters"
      :active-tab="qualityDetailTab"
      :error="qualityDetailError"
      @close="closeQualityDetail"
      @retry-detail="retryQualityDetail"
      @tab-change="changeQualityDetailTab"
      @load-errors="applyQualityErrorFilters"
      @error-page-change="changeQualityErrorPage"
      @error-page-size-change="changeQualityErrorPageSize"
    />

    <el-dialog v-model="reassignDialog" title="修正景归属" width="480px" append-to-body>
      <el-form label-width="100px">
        <el-form-item label="景">{{ reassignForm.scene_id }}</el-form-item>
        <el-form-item label="目标数据集"><el-input v-model="reassignForm.target_dataset_id" /></el-form-item>
        <el-form-item label="修正原因"><el-input v-model="reassignForm.reason" type="textarea" :rows="3" /></el-form-item>
      </el-form>
      <template #footer><el-button @click="reassignDialog = false">取消</el-button><el-button type="primary" :disabled="!reassignForm.target_dataset_id || !reassignForm.reason.trim()" @click="confirmReassign">确认修正</el-button></template>
    </el-dialog>
    <el-dialog v-model="queueConfirmDialog" title="确认加入剖分批次" width="440px" append-to-body>
      <el-form label-width="76px"><el-form-item label="批次名称"><el-input v-model="draftName" maxlength="160" show-word-limit /></el-form-item></el-form>
      <el-descriptions :column="1" border>
        <el-descriptions-item label="数据集">{{ detail?.overview?.dataset_title || detail?.overview?.dataset_code || datasetId }}</el-descriptions-item>
        <el-descriptions-item label="已选波段">{{ selectedPartitionBandIds.length }} 个</el-descriptions-item>
        <el-descriptions-item label="格网">{{ gridTypes.find((grid) => grid.value === repartitionGridType)?.label }}</el-descriptions-item>
        <el-descriptions-item label="层级">{{ nativeLevelLabel(repartitionGridType, repartitionGridLevel) }}</el-descriptions-item>
      </el-descriptions>
      <template #footer><el-button @click="queueConfirmDialog = false">取消</el-button><el-button type="primary" :disabled="!draftName.trim()" @click="queuePartition">确认加入</el-button></template>
    </el-dialog>
  </DetailDrawer>
</template>

<style scoped>
.drawer-actions, .section-actions { display: flex; justify-content: flex-end; gap: 8px; margin-bottom: 10px; }
.linked-quality-record { color: var(--el-color-success); font-weight: 600; }
.metadata-form { max-width: 680px; padding-top: 8px; }
.metadata-error { margin-bottom: 14px; }
.dataset-access-control { display: flex; align-items: center; flex-wrap: wrap; gap: 12px 18px; margin-top: 16px; padding: 12px; border: 1px solid #dfe5ec; border-radius: 6px; background: #fbfcfd; }
.dataset-access-control h3 { margin: 0; color: #344054; font-size: 13px; font-weight: 600; }
.dataset-access-control :deep(.el-checkbox-group) { display: flex; flex-wrap: wrap; gap: 6px 14px; }
.repartition-toolbar { display: grid; grid-template-columns: minmax(180px, 1fr) max-content; gap: 10px 16px; margin-bottom: 14px; padding: 11px 13px; border: 1px solid #dfe5ec; border-radius: 6px; background: #fbfcfd; }
.repartition-heading { display: flex; min-width: 0; flex-direction: column; gap: 2px; }
.repartition-heading strong { color: #263247; font-size: 13px; }
.repartition-heading span { color: #7b8493; font-size: 11px; }
.repartition-controls { display: grid; grid-template-columns: max-content max-content; align-items: end; gap: 10px; }
.repartition-controls label { display: grid; grid-template-columns: 1fr; gap: 3px; color: #667085; font-size: 10px; }
.repartition-controls label:first-child :deep(.el-select) { width: 132px; }
.repartition-controls label:last-child :deep(.el-select) { width: 142px; }
.level-control { display: flex; align-items: center; gap: 4px; }
.level-control :deep(.el-button) { width: 28px; padding: 0; }
.repartition-actions { display: grid; grid-column: 1 / -1; grid-template-columns: minmax(124px, 1fr) minmax(136px, 1fr) minmax(136px, 1fr); align-items: center; gap: 12px; padding-top: 9px; border-top: 1px solid #e7ebf0; }
.selection-action { display: flex; min-height: 32px; align-items: center; padding: 0 10px; border: 1px solid #d8dee7; border-radius: 4px; background: #fff; }
.batch-action { width: 100%; margin: 0 !important; }
.dataset-grid-summary { display: flex; flex-direction: column; gap: 6px; margin-bottom: 12px; }
.grid-summary-row { --grid-accent: #52748a; --grid-soft: #eef3f6; display: grid; grid-template-columns: 150px minmax(0, 1fr); align-items: center; min-height: 42px; padding: 7px 11px; border: 1px solid color-mix(in srgb, var(--grid-accent) 26%, #fff); border-left: 3px solid var(--grid-accent); border-radius: 4px; background: var(--grid-soft); }
.grid-summary-row.grid-mgrs, .grid-mgrs { --grid-accent: #5d7c70; --grid-soft: #eef4f1; }
.grid-summary-row.grid-isea4h, .grid-isea4h { --grid-accent: #85735b; --grid-soft: #f4f1ec; }
.grid-summary-row > strong { display: flex; align-items: center; gap: 7px; color: #344054; font-size: 12px; }
.grid-summary-row i, .scene-grid-summary i { width: 7px; height: 7px; border-radius: 50%; background: var(--grid-accent); }
.grid-summary-row > div { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); }
.grid-summary-row span { color: #667085; font-size: 11px; }
.grid-summary-row b { margin-left: 4px; color: var(--grid-accent); font-size: 13px; }
.dataset-scene-hierarchy { display: flex; flex-direction: column; }
.dataset-scene-group { padding: 12px 0 14px; border-bottom: 1px solid var(--el-border-color-lighter); }
.scene-toggle { cursor: pointer; }
.scene-toggle:hover { background: #f7fafc; }
.scene-toggle-mark { color: var(--el-color-primary) !important; font-size: 11px !important; }
.dataset-scene-group > header { display: flex; align-items: center; justify-content: space-between; gap: 16px; margin-bottom: 9px; }
.dataset-scene-group > header > div:first-child { display: flex; min-width: 0; flex-direction: column; gap: 2px; }
.data-level-label { color: var(--el-color-primary); font-size: 10px; font-weight: 600; letter-spacing: .04em; }
.dataset-scene-group > header strong { color: var(--el-text-color-primary); font-size: 13px; overflow-wrap: anywhere; }
.dataset-scene-group > header span { color: var(--el-text-color-secondary); font-size: 11px; overflow-wrap: anywhere; }
.scene-header-meta { display: flex; flex: none; align-items: center; gap: 10px; }
.scene-grid-summary { display: flex; flex-direction: column; gap: 3px; }
.scene-grid-summary span { --grid-accent: #52748a; display: flex; align-items: center; gap: 4px; color: var(--el-text-color-secondary); font-size: 10px; white-space: nowrap; }
.managed-band-list { display: flex; flex-direction: column; margin-left: 20px; border-left: 2px solid #c7d9e9; }
.managed-band-row { display: grid; grid-template-columns: minmax(300px, 1.8fr) minmax(72px, .5fr) minmax(72px, .5fr) minmax(130px, .8fr); gap: 9px; align-items: center; min-height: 48px; padding: 7px 10px; border-bottom: 1px solid var(--el-border-color-extra-light); }
.managed-band-row > div { display: flex; min-width: 0; flex-direction: column; gap: 2px; }
.managed-band-row strong { color: #2d628d; font-size: 12px; overflow-wrap: anywhere; }
.managed-band-row span { color: var(--el-text-color-secondary); font-size: 11px; overflow-wrap: anywhere; }
.managed-band-identity { align-items: flex-start !important; }
.band-grid-tags { display: grid; width: min(100%, 220px); grid-template-columns: 1fr; gap: 4px; margin-top: 4px; }
.band-grid-status { --grid-accent: #52748a; --grid-soft: #eef3f6; display: flex; align-items: center; justify-content: space-between; gap: 4px; padding: 3px 7px; border: 1px solid var(--grid-accent); border-radius: 3px; font-size: 10px !important; line-height: 1.35; }
.band-grid-status :deep(.el-button) { padding: 0; font-size: 10px; }
.band-grid-status.is-empty { background: transparent; color: var(--grid-accent); }
.band-grid-status.is-progress { background: var(--grid-soft); color: var(--grid-accent); }
.band-grid-status.is-ingested { background: var(--grid-accent); color: #fff; }
.band-grid-status.is-error { border-style: dashed; background: #fff7f6; color: #a64b45; }
.scene-grid-summary .grid-mgrs, .band-grid-status.grid-mgrs { --grid-accent: #5d7c70; --grid-soft: #eef4f1; }
.scene-grid-summary .grid-isea4h, .band-grid-status.grid-isea4h { --grid-accent: #85735b; --grid-soft: #f4f1ec; }
.managed-band-empty { margin-left: 20px; padding: 10px; border-left: 2px solid var(--el-border-color); color: var(--el-text-color-secondary); font-size: 12px; }
.hierarchy-pagination { display: flex; justify-content: flex-end; padding-top: 14px; }
.dataset-workflow { display: grid; grid-template-columns: repeat(4, 1fr); margin: 2px 0 18px; border-bottom: 1px solid #e1e6ed; }
.workflow-step { position: relative; display: flex; align-items: center; gap: 9px; min-width: 0; padding: 10px 8px 16px; color: #7b8495; }
.workflow-step:not(:last-child)::after { position: absolute; top: 24px; right: -12%; width: 24%; height: 2px; background: #d9dee7; content: ''; }
.workflow-marker { display: grid; flex: 0 0 28px; height: 28px; place-items: center; border: 1px solid #cdd4df; border-radius: 50%; background: #fff; font-size: 12px; font-weight: 650; }
.workflow-step > span:last-child { display: flex; flex-direction: column; min-width: 0; }
.workflow-step strong { color: #495468; font-size: 13px; }
.workflow-step small { margin-top: 2px; font-size: 12px; }
.workflow-step.done .workflow-marker { border-color: #38a47a; background: #38a47a; color: #fff; }
.workflow-step.done strong { color: #17694d; }
.workflow-step.error .workflow-marker { border-color: #d95050; background: #fff2f2; color: #b83232; }
.workflow-step.error strong { color: #a93434; }
@media (max-width: 640px) {
  .repartition-toolbar { grid-template-columns: 1fr; }
  .repartition-controls { grid-template-columns: 1fr 1fr; }
  .repartition-controls label:first-child :deep(.el-select), .repartition-controls label:last-child :deep(.el-select) { width: 100%; }
  .repartition-actions { grid-template-columns: 1fr; }
  .grid-summary-row { grid-template-columns: 1fr; gap: 6px; }
  .dataset-scene-group > header { align-items: flex-start; flex-direction: column; }
  .scene-header-meta { flex-wrap: wrap; }
  .managed-band-list, .managed-band-empty { margin-left: 8px; }
  .managed-band-row { grid-template-columns: 1fr 1fr; }
  .dataset-workflow { grid-template-columns: repeat(2, 1fr); }
  .workflow-step::after { display: none; }
}
.detail-cell { display: flex; flex-direction: column; gap: 2px; min-width: 0; }
.detail-cell strong { color: var(--el-text-color-primary); font-weight: 600; overflow-wrap: anywhere; }
.detail-cell span { color: var(--el-text-color-secondary); font-size: 12px; }
.time-cell { display: flex; flex-direction: column; gap: 2px; color: var(--el-text-color-secondary); font-size: 12px; line-height: 1.45; }
.tag-stack { display: flex; flex-direction: column; align-items: flex-start; gap: 4px; }
.cell-muted { color: var(--el-text-color-secondary); font-size: 12px; }
.cell-error { display: -webkit-box; overflow: hidden; color: var(--el-color-danger); font-size: 12px; line-height: 1.45; overflow-wrap: anywhere; -webkit-box-orient: vertical; -webkit-line-clamp: 2; }
.cell-file { display: block; overflow: hidden; color: var(--el-text-color-primary); font-size: 12px; text-overflow: ellipsis; white-space: nowrap; }
.quality-records-table :deep(.el-table__row) { cursor: pointer; }
</style>
