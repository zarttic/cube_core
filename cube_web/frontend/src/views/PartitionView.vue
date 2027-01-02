<script setup>
import { computed, defineAsyncComponent, onMounted, ref } from 'vue';
import { ElMessage } from 'element-plus';
import { ArrowUndoOutline } from '@vicons/ionicons5';

import { requestGet, requestJson } from '@/api/client';
import { createRequestScope } from '@/api/requestScope';
import { authRequired } from '@/config';
import router from '@/router';
import { usePartitionStore } from '@/stores/partition';
import { takePartitionSelection } from '@/stores/partitionTransfer';
import { useSubUserStore } from '@/stores/subUser';
import { derivedPartitionMethod, gridDefinition, mgrsPreviewUtmCrs, nativeLevelLabel, withFixedPartitionOptions } from '@/utils/grid';
import { qualityExecutionErrorLabel } from '@/utils/qualityLabels';
import { notifyApiError } from '@/utils/errorHandler';
import DataManagementView from '@/views/DataManagementView.vue';
import QualityView from '@/views/QualityView.vue';
import BatchAssetsPanel from '@/views/partition/BatchAssetsPanel.vue';
import GridParameters from '@/views/partition/GridParameters.vue';

const GlobeMap = defineAsyncComponent(() => import('@/components/GlobeMap.vue'));

const productModules = Object.freeze([
  { value: 'optical', label: '光学遥感', title: '光学遥感数据剖分' },
  { value: 'carbon', label: '碳卫星', title: '碳卫星数据剖分' },
  { value: 'radar', label: '雷达遥感', title: '雷达遥感数据剖分' },
  { value: 'product', label: '信息产品', title: '信息产品数据剖分' },
]);
const modules = Object.freeze([
  ...productModules.map((module) => ({ ...module, permission: 'data_import:view' })),
  { value: 'quality', label: '自动化质检', permission: 'data_import:view' },
  { value: 'ingest', label: '数据管理与入库', permission: 'data_import:view' },
]);

const store = usePartitionStore();
const accessStore = useSubUserStore();
const activeModule = ref('optical');
const datasetDrawerVisible = ref(false);
const gridPreviewLoading = ref(false);
const carbonFootprintLoading = ref(false);
const mapPreviewVisible = ref(true);
const gridGeometriesByModule = ref({});
const gridPreviewMetaByModule = ref({});
// 预览超过服务端上限时会被截断，这里保存服务端给出的说明文字（不用弹窗，避免遮挡面板）。
const gridPreviewNotice = ref('');
// dataset selection key -> { cells, footprints }（在“已载入数据”面板对应行内展示）
const cellCountsByDataset = ref({});
const footprintCountsByDataset = ref({});
const mapSourceGeometriesByModule = ref({});
const mapGridLegendsByModule = ref({});
const carbonFootprintsByModule = ref({});
let gridPreviewGeneration = 0;
let carbonFootprintGeneration = 0;
// 碳卫星的格网预览和足迹预览分别响应；用递增票据保证重叠请求只让最新发起的结果落到足迹图层。
let footprintTicket = 0;
let appliedFootprintTicket = 0;
const gridPreviewScope = createRequestScope();
const carbonFootprintScope = createRequestScope();
const gridPreviewColors = Object.freeze({ geohash: '#2f73d9', mgrs: '#16836f', isea4h: '#d97706' });
const moduleForms = ref(Object.fromEntries(productModules.map(({ value }) => [value, {
  gridType: value === 'carbon' ? 'isea4h' : 'geohash',
  requestedGridLevel: value === 'carbon' ? 6 : 4,
  workerContainerLimit: 0,
}])));

const activeProduct = computed(() => productModules.find((item) => item.value === activeModule.value) || null);
const visibleModules = computed(() => modules.filter((module) => (
  !authRequired() || accessStore.can(module.permission)
)));
const canOperate = computed(() => !authRequired() || accessStore.can('data_import:operate'));
const activeDatasets = computed(() => store.datasetsFor(activeModule.value));
const gridConfigLocked = computed(() => activeDatasets.value.some((dataset) => (
  dataset.grid_config_locked === true || dataset.selection_source === 'dataset'
)));
const gridLevelLocked = computed(() => activeDatasets.value.length > 0
  && activeDatasets.value.some((dataset) => dataset.grid_level_unlocked !== true));

function partitionErrorLabel(error, fallback) {
  const message = String(error?.message || '').trim();
  if (!message) return fallback;
  return qualityExecutionErrorLabel(error).replace(/^质检执行异常：/, '任务执行异常：');
}

function fallbackGridLevel(gridType) {
  if (gridType === 'mgrs') return 1;
  if (gridType === 'isea4h') return 6;
  return 4;
}

function recommendedGridLevel(dataset, gridType) {
  const definition = gridDefinition(gridType);
  const suggested = Number(dataset?.suggested_grid_levels?.[gridType]);
  return Number.isInteger(suggested) && suggested >= definition.minLevel && suggested <= definition.maxLevel
    ? suggested
    : fallbackGridLevel(gridType);
}

const formModel = computed({
  get: () => ({ ...store.form, ...moduleForms.value[activeModule.value] }),
  set: (value) => {
    if (activeProduct.value) {
      const currentSettings = moduleForms.value[activeModule.value];
      const requestedWorkerContainerLimit = Number(value.workerContainerLimit);
      const workerContainerLimit = Number.isInteger(requestedWorkerContainerLimit)
        && requestedWorkerContainerLimit >= 0
        ? requestedWorkerContainerLimit
        : currentSettings.workerContainerLimit;
      if (gridConfigLocked.value) {
        moduleForms.value[activeModule.value] = { ...currentSettings, workerContainerLimit };
        return;
      }
      const gridTypeChanged = value.gridType !== currentSettings.gridType;
      if (!gridTypeChanged && gridLevelLocked.value) {
        moduleForms.value[activeModule.value] = { ...currentSettings, workerContainerLimit };
        return;
      }
      const definition = gridDefinition(value.gridType);
      const requestedLevel = Number(value.requestedGridLevel);
      const requestedGridLevel = Number.isInteger(requestedLevel)
        && requestedLevel >= definition.minLevel
        && requestedLevel <= definition.maxLevel
        ? requestedLevel
        : definition.minLevel;
      const settings = {
        gridType: value.gridType,
        requestedGridLevel: gridTypeChanged && activeDatasets.value.length
          ? recommendedGridLevel(activeDatasets.value[0], value.gridType)
          : requestedGridLevel,
        workerContainerLimit,
      };
      moduleForms.value[activeModule.value] = settings;
      store.setDatasets(activeModule.value, activeDatasets.value.map((dataset) => ({
        ...dataset,
        grid_level_unlocked: gridTypeChanged ? false : dataset.grid_level_unlocked,
        partition: withFixedPartitionOptions({
          ...dataset.partition,
          grid_type: settings.gridType,
          requested_grid_level: gridTypeChanged
            ? recommendedGridLevel(dataset, settings.gridType)
            : settings.requestedGridLevel,
          partition_method: derivedPartitionMethod(settings.gridType),
        }),
      })));
    }
  },
});

function normalizeBbox(bbox) {
  if (!Array.isArray(bbox) || bbox.length !== 4) return null;
  const [rawWest, rawSouth, rawEast, rawNorth] = bbox.map(Number);
  if (![rawWest, rawSouth, rawEast, rawNorth].every(Number.isFinite)) return null;
  const west = Math.max(-180, Math.min(180, rawWest));
  const south = Math.max(-90, Math.min(90, rawSouth));
  const east = Math.max(-180, Math.min(180, rawEast));
  const north = Math.max(-90, Math.min(90, rawNorth));
  if (![west, south, east, north].every(Number.isFinite) || west >= east || south >= north) return null;
  return [west, south, east, north];
}

function bboxGeometry(bbox) {
  const normalized = normalizeBbox(bbox);
  if (!normalized) return null;
  const [west, south, east, north] = normalized;
  const displaySouth = Math.max(-89.999, south);
  const displayNorth = Math.min(89.999, north);
  // Cesium rejects a ground polygon edge when its endpoints are nearly antipodal.
  if (west <= -179.999 && east >= 179.999 && south <= -89.999 && north >= 89.999) {
    const longitudes = [-180, -90, 0, 90, 180];
    const latitudes = [displaySouth, 0, displayNorth];
    return {
      type: 'MultiPolygon',
      coordinates: longitudes.slice(0, -1).flatMap((sliceWest, longitudeIndex) => (
        latitudes.slice(0, -1).map((sliceSouth, latitudeIndex) => {
          const sliceEast = longitudes[longitudeIndex + 1];
          const sliceNorth = latitudes[latitudeIndex + 1];
          return [[
            [sliceWest, sliceSouth],
            [sliceEast, sliceSouth],
            [sliceEast, sliceNorth],
            [sliceWest, sliceNorth],
            [sliceWest, sliceSouth],
          ]];
        })
      )),
    };
  }
  return {
    type: 'Polygon',
    coordinates: [[
      [west, displaySouth], [east, displaySouth], [east, displayNorth],
      [west, displayNorth], [west, displaySouth],
    ]],
  };
}

function buildSelectedGeometries(datasets) {
  return datasets.flatMap((dataset) => (
    (dataset.assets || []).map((asset) => {
      const geometry = bboxGeometry(asset.bbox);
      if (!geometry) return null;
      return {
        geometry,
        label: dataset.dataset_title || dataset.dataset_code || dataset.dataset_id,
        color: '#e53935',
        fillOpacity: 0.18,
        weight: 2,
      };
    }).filter(Boolean)
  ));
}

function buildGridLegends(datasets) {
  const legends = new Map();
  datasets.forEach((dataset) => {
    const partition = dataset.partition;
    if (!partition?.grid_type) return;
    const key = `${partition.grid_type}:${partition.requested_grid_level}`;
    if (!legends.has(key)) legends.set(key, {
      key,
      color: gridPreviewColors[partition.grid_type] || '#7c3aed',
      label: `${gridDefinition(partition.grid_type)?.label || partition.grid_type} · ${nativeLevelLabel(partition.grid_type, partition.requested_grid_level)}`,
    });
  });
  return [...legends.values()];
}

function rememberMapSelection(moduleName, datasets) {
  if (!datasets.length) {
    const sourceGeometries = { ...mapSourceGeometriesByModule.value };
    const gridLegends = { ...mapGridLegendsByModule.value };
    delete sourceGeometries[moduleName];
    delete gridLegends[moduleName];
    mapSourceGeometriesByModule.value = sourceGeometries;
    mapGridLegendsByModule.value = gridLegends;
    return;
  }
  mapSourceGeometriesByModule.value = {
    ...mapSourceGeometriesByModule.value,
    [moduleName]: buildSelectedGeometries(datasets),
  };
  mapGridLegendsByModule.value = {
    ...mapGridLegendsByModule.value,
    [moduleName]: buildGridLegends(datasets),
  };
}

const selectedGeometries = computed(() => (
  activeDatasets.value.length
    ? buildSelectedGeometries(activeDatasets.value)
    : mapSourceGeometriesByModule.value[activeModule.value] || []
));
const activeGridGeometries = computed(() => gridGeometriesByModule.value[activeModule.value] || []);
const gridGeometries = computed(() => Object.values(gridGeometriesByModule.value).flat());
const activeCarbonFootprints = computed(() => carbonFootprintsByModule.value[activeModule.value] || []);
const carbonFootprintGeometries = computed(() => activeCarbonFootprints.value.flatMap((item, index) => {
  if (!item.geometry) return [];
  return [{
    geometry: item.geometry,
    label: item.observation_id || `足迹 ${index + 1}`,
    color: '#16836f',
    fillColor: '#16836f',
    fillOpacity: 0.18,
    weight: 1.25,
  }];
}));
const sourcePreviewGeometries = computed(() => [
  ...selectedGeometries.value,
  ...(activeModule.value === 'carbon' ? carbonFootprintGeometries.value : []),
]);
// Carbon source scenes are organized as observation footprints; both the
// selected asset bounds and loaded footprints remain visible on the map.
const mapGeometries = computed(() => (
  !mapPreviewVisible.value
    ? []
    // Keep the source footprint visible, but draw the selected grid last so
    // overlapping scene footprints cannot visually hide the grid boundaries.
    : [...sourcePreviewGeometries.value, ...activeGridGeometries.value]
));
const activeGridLegends = computed(() => (
  activeDatasets.value.length
    ? buildGridLegends(activeDatasets.value)
    : mapGridLegendsByModule.value[activeModule.value] || []
));
const activeBandUnitCount = computed(() => activeDatasets.value.reduce((total, dataset) => (
  total + (Array.isArray(dataset.band_unit_ids) ? dataset.band_unit_ids.length : (dataset.scenes || []).length)
), 0));
const selectedSourceBatchIds = computed(() => [...new Set(activeDatasets.value.flatMap((dataset) => (
  (dataset.scenes || []).flatMap((scene) => [
    ...(Array.isArray(scene.source_batch_ids) ? scene.source_batch_ids : []),
    scene.load_batch_id,
  ])
)).map((value) => String(value || '').trim()).filter(Boolean))]);

function selectedCarbonSceneIds() {
  return [...new Set(activeDatasets.value.flatMap((dataset) => (
    (dataset.scenes || []).map((scene) => String(scene.scene_id || '').trim())
  )).filter(Boolean))];
}

function selectModule(moduleName) {
  if (!visibleModules.value.some((module) => module.value === moduleName)) return;
  const moduleChanged = activeModule.value !== moduleName;
  activeModule.value = moduleName;
  datasetDrawerVisible.value = false;
  if (moduleChanged) {
    cancelPreviewRequests();
    // Each product page owns its preview state. Switching pages must not
    // discard a previously loaded grid or its source-frame snapshot.
    mapPreviewVisible.value = Boolean(
      activeGridGeometries.value.length || selectedGeometries.value.length,
    );
  }
}

function nextFootprintTicket() {
  footprintTicket += 1;
  return footprintTicket;
}

function invalidateFootprintTicket() {
  footprintTicket += 1;
  appliedFootprintTicket = footprintTicket;
}

function footprintCountsFor(items) {
  const byScene = sceneSelectionKeys();
  const footprintCounts = {};
  items.forEach((item) => {
    const key = byScene.get(String(item?.scene_id || '').trim());
    if (key) footprintCounts[key] = (footprintCounts[key] || 0) + 1;
  });
  if (!Object.keys(footprintCounts).length) {
    const keys = [...uniqueDatasetSelectionKeys().values()];
    if (keys.length === 1) footprintCounts[keys[0]] = items.length;
  }
  return footprintCounts;
}

function applyCarbonFootprints(items, ticket) {
  if (ticket <= appliedFootprintTicket) return false;
  appliedFootprintTicket = ticket;
  carbonFootprintsByModule.value = { ...carbonFootprintsByModule.value, carbon: items };
  footprintCountsByDataset.value = footprintCountsFor(items);
  return true;
}

async function loadCarbonFootprints() {
  const sceneIds = selectedCarbonSceneIds();
  if (!sceneIds.length || !selectedSourceBatchIds.value.length) {
    ElMessage.warning('请先选择碳卫星数据集和景。');
    return;
  }
  const request = carbonFootprintScope.begin();
  const generation = ++carbonFootprintGeneration;
  const ticket = nextFootprintTicket();
  carbonFootprintLoading.value = true;
  try {
    const response = await requestJson('/v1/partition/carbon/footprints', {
      source_batch_ids: selectedSourceBatchIds.value,
      scene_ids: sceneIds,
    }, { signal: request.signal });
    if (generation !== carbonFootprintGeneration
      || !carbonFootprintScope.isCurrent(request.token)
      || activeModule.value !== 'carbon') return;
    const items = Array.isArray(response.items) ? response.items : [];
    if (!applyCarbonFootprints(items, ticket)) return;
    mapPreviewVisible.value = true;
    const unavailableCount = Array.isArray(response.unavailable_sources) ? response.unavailable_sources.length : 0;
    const suffix = response.truncated ? '，已按上限截断' : '';
    if (unavailableCount || response.truncated) {
      ElMessage.warning(`已加载 ${items.length} 个碳卫星足迹${suffix}；${unavailableCount} 个源文件不可访问。`);
    }
  } catch (error) {
    if (generation === carbonFootprintGeneration
      && carbonFootprintScope.isCurrent(request.token)
      && error?.name !== 'AbortError') notifyApiError(error, { scope: 'PartitionView', message: partitionErrorLabel(error, '加载碳卫星足迹失败。') });
  } finally {
    if (generation === carbonFootprintGeneration && carbonFootprintScope.isCurrent(request.token)) {
      carbonFootprintLoading.value = false;
    }
  }
}

function resetCarbonFootprints() {
  carbonFootprintScope.cancel();
  carbonFootprintGeneration += 1;
  carbonFootprintLoading.value = false;
  invalidateFootprintTicket();
  carbonFootprintsByModule.value = { ...carbonFootprintsByModule.value, carbon: [] };
  footprintCountsByDataset.value = {};
}

function cancelPreviewRequests() {
  gridPreviewScope.cancel();
  carbonFootprintScope.cancel();
  gridPreviewGeneration += 1;
  carbonFootprintGeneration += 1;
  gridPreviewLoading.value = false;
  carbonFootprintLoading.value = false;
}

function selectReloadBatch(reloadBatch) {
  const rawDatasets = reloadBatch?.selection?.datasets || [];
  if (!rawDatasets.length) return;
  const datasets = rawDatasets.map((dataset) => {
    const scenes = Array.isArray(dataset.scenes) ? dataset.scenes : [];
    const assets = Array.isArray(dataset.assets) && dataset.assets.length
      ? dataset.assets
      : scenes.filter((scene) => normalizeBbox(scene.bbox)).map((scene) => ({
          asset_id: scene.source_asset_id || scene.scene_id,
          scene_id: scene.scene_id,
          bbox: scene.bbox,
          crs: scene.crs || dataset.crs || null,
          asset_role: 'data',
        }));
    return { ...dataset, scenes, assets };
  });
  const dataType = reloadBatch.data_type || datasets[0]?.data_type;
  store.mergeDatasets(dataType, datasets);
  activeModule.value = dataType || activeModule.value;
  const partition = datasets[0]?.partition;
  moduleForms.value[activeModule.value] = {
    gridType: partition.grid_type,
    requestedGridLevel: Number(partition.requested_grid_level),
    workerContainerLimit: moduleForms.value[activeModule.value].workerContainerLimit,
  };
  rememberMapSelection(activeModule.value, activeDatasets.value);
  datasetDrawerVisible.value = false;
  mapPreviewVisible.value = true;
  cancelPreviewRequests();
  setModuleGridPreview(activeModule.value, []);
  gridPreviewNotice.value = '';
  cellCountsByDataset.value = {};
  footprintCountsByDataset.value = {};
  if (activeModule.value === 'carbon') resetCarbonFootprints();
  refreshGridPreviewForSelection();
  ElMessage.success('已载入正式重新载入批次，请确认后提交。');
}

function queueManagedPartition(reloadBatch) {
  selectReloadBatch(reloadBatch);
  datasetDrawerVisible.value = true;
}

function setModuleGridPreview(moduleName, geometries, meta = {}) {
  gridGeometriesByModule.value = { ...gridGeometriesByModule.value, [moduleName]: geometries };
  gridPreviewMetaByModule.value = { ...gridPreviewMetaByModule.value, [moduleName]: meta };
}

async function submit() {
  if (!canOperate.value) {
    ElMessage.warning('当前账号没有数据载入操作权限。');
    return;
  }
  const moduleName = activeModule.value;
  const contextVersion = store.contextVersionFor(moduleName);
  rememberMapSelection(moduleName, activeDatasets.value);
  // Keep the rendered layers, but invalidate any request started for the
  // pre-submit selection so a late response cannot overwrite the snapshot.
  cancelPreviewRequests();
  try {
    Object.assign(store.form, moduleForms.value[moduleName]);
    const response = await store.submit(moduleName);
    store.clearDatasets(moduleName, contextVersion);
    datasetDrawerVisible.value = false;
    const partitionRunId = response?.partition_run_id || response?.run_id || '';
    if (response?.merged) {
      const attemptNo = Math.max(1, Number(response?.attempt_no) || 1);
      ElMessage.success(partitionRunId
        ? `剖分任务已提交，剖分批次：${partitionRunId}（已合并到已有剖分记录，第 ${attemptNo} 次剖分）`
        : `剖分任务已提交（已合并到已有剖分记录，第 ${attemptNo} 次剖分）。`);
    } else {
      ElMessage.success(partitionRunId ? `剖分任务已提交，剖分批次：${partitionRunId}` : '剖分任务已提交。');
    }
  } catch (error) {
    notifyApiError(error, { scope: 'PartitionView', message: partitionErrorLabel(error, '提交剖分失败。') });
  }
}

function reset() {
  const currentType = activeModule.value;
  store.clearDatasets(currentType);
  rememberMapSelection(currentType, []);
  cancelPreviewRequests();
  setModuleGridPreview(currentType, []);
  gridPreviewNotice.value = '';
  cellCountsByDataset.value = {};
  footprintCountsByDataset.value = {};
  if (currentType === 'carbon') resetCarbonFootprints();
}

// 与 BatchAssetsPanel.selectionKey 相同：面板行的键必须一致才能对上号。
function datasetSelectionKey(dataset) {
  if (dataset?.selection_id) return String(dataset.selection_id);
  return dataset?.source_batch_id ? `${dataset.source_batch_id}:${dataset.dataset_id}` : String(dataset?.dataset_id || '');
}

// 行内计数的键：同一 dataset_id 只有一行时用 dataset_id，否则退回 selectionKey。
// 必须与 BatchAssetsPanel.datasetRowKey 完全一致，否则计数落不到行上。
function uniqueDatasetSelectionKeys() {
  const datasets = activeDatasets.value;
  const byDatasetId = new Map();
  datasets.forEach((dataset) => {
    const id = String(dataset?.dataset_id || '');
    byDatasetId.set(id, (byDatasetId.get(id) || 0) + 1);
  });
  return new Map(datasets.map((dataset) => [
    datasetSelectionKey(dataset),
    byDatasetId.get(String(dataset?.dataset_id || '')) === 1
      ? String(dataset.dataset_id || '')
      : datasetSelectionKey(dataset),
  ]));
}

// 碳卫星按景归属：一个景只属于一个数据集行，返回 scene_id -> 行键。
function sceneSelectionKeys() {
  const keys = uniqueDatasetSelectionKeys();
  const byScene = new Map();
  activeDatasets.value.forEach((dataset) => {
    (dataset.scenes || []).forEach((scene) => {
      const sceneId = String(scene?.scene_id || '').trim();
      if (sceneId) byScene.set(sceneId, keys.get(datasetSelectionKey(dataset)));
    });
  });
  return byScene;
}

function mergeCounts(current, additions) {
  const next = { ...current };
  Object.entries(additions).forEach(([key, value]) => {
    if (value) next[key] = value;
  });
  return next;
}

async function loadGridPreview(partition, bbox, signal, previewCrs = null) {
  const response = await requestJson('/v1/grid/cover', {
    grid_type: partition.grid_type,
    requested_grid_level: Number(partition.requested_grid_level),
    cover_mode: 'intersect',
    boundary_type: 'polygon',
    geometry: null,
    bbox,
    crs: 'EPSG:4326',
    preview_mode: partition.grid_type === 'mgrs' ? 'continuous' : 'native',
    preview_crs: previewCrs,
  }, { signal });
  const cells = Array.isArray(response.preview_cells) && response.preview_cells.length
    ? response.preview_cells
    : (response.cells || []);
  return {
    cells: cells.map((cell) => ({ ...cell, preview_grid_type: partition.grid_type })),
    actualCount: Array.isArray(response.cells)
      ? response.cells.length
      : Number(response.statistics?.cell_count || 0),
    notice: typeof response.notice === 'string' ? response.notice : '',
  };
}

function renderGridCells(cells) {
  const uniqueKeys = new Set();
  const rendered = new Map();
  cells.forEach((cell) => {
    const geometry = cell.geometry || bboxGeometry(cell.bbox);
    if (!geometry || !cell.space_code) return;
    const key = [cell.preview_grid_type, cell.grid_level, cell.space_code].join(':');
    if (uniqueKeys.has(key)) return;
    uniqueKeys.add(key);
    rendered.set(key, {
      geometry,
      label: cell.space_code,
      color: gridPreviewColors[cell.preview_grid_type] || '#7c3aed',
      fillColor: gridPreviewColors[cell.preview_grid_type] || '#7c3aed',
      fillOpacity: 0.07,
      weight: 1.5,
    });
  });
  return { geometries: [...rendered.values()], total: uniqueKeys.size };
}

async function loadCarbonGridPreview() {
  const sceneIds = selectedCarbonSceneIds();
  if (!sceneIds.length || !selectedSourceBatchIds.value.length) {
    ElMessage.warning('请先选择碳卫星数据集和景。');
    return;
  }
  const partition = activeDatasets.value[0]?.partition || {
    grid_type: formModel.value.gridType,
    requested_grid_level: Number(formModel.value.requestedGridLevel),
  };
  const generation = ++gridPreviewGeneration;
  const ticket = nextFootprintTicket();
  const request = gridPreviewScope.begin();
  gridPreviewLoading.value = true;
  try {
    const response = await requestJson('/v1/partition/carbon/grid-preview', {
      source_batch_ids: selectedSourceBatchIds.value,
      scene_ids: sceneIds,
      grid_type: partition.grid_type,
      requested_grid_level: Number(partition.requested_grid_level),
    }, { signal: request.signal });
    if (generation !== gridPreviewGeneration
      || !gridPreviewScope.isCurrent(request.token)
      || activeModule.value !== 'carbon') return;
    mapPreviewVisible.value = true;
    const rendered = renderGridCells((response.cells || []).map((cell) => ({
      ...cell,
      preview_grid_type: partition.grid_type,
    })));
    setModuleGridPreview('carbon', rendered.geometries, {
      limited: Boolean(response.cell_limit_reached),
      total: rendered.total,
    });
    // 格网单元按数据集分别统计：每个数据集只渲染它自己那些景的格网。
    const byScene = sceneSelectionKeys();
    const cellCounts = {};
    const sceneIdsByKey = new Map();
    sceneIds.forEach((sceneId) => {
      const key = byScene.get(String(sceneId).trim());
      if (key) sceneIdsByKey.set(key, [...(sceneIdsByKey.get(key) || []), sceneId]);
    });
    sceneIdsByKey.forEach((ids, key) => {
      const owned = new Set(ids);
      const cells = (response.cells || []).filter((cell) => !cell.scene_id || owned.has(String(cell.scene_id)));
      if (cells.length) cellCounts[key] = renderGridCells(cells.map((cell) => ({ ...cell, preview_grid_type: partition.grid_type }))).total;
    });
    if (!Object.keys(cellCounts).length && sceneIdsByKey.size === 1) {
      cellCounts[[...sceneIdsByKey.keys()][0]] = rendered.total;
    }
    cellCountsByDataset.value = mergeCounts(cellCountsByDataset.value, cellCounts);
    const footprintItems = Array.isArray(response.items) ? response.items : [];
    const footprintsApplied = applyCarbonFootprints(footprintItems, ticket);
    const unavailableCount = Array.isArray(response.unavailable_sources) ? response.unavailable_sources.length : 0;
    if (footprintsApplied && unavailableCount) {
      ElMessage.warning(`已加载 ${rendered.geometries.length} 个格网单元和 ${footprintItems.length} 个足迹；${unavailableCount} 个源文件不可访问。`);
    }
  } catch (error) {
    if (generation === gridPreviewGeneration
      && gridPreviewScope.isCurrent(request.token)
      && error?.name !== 'AbortError') notifyApiError(error, { scope: 'PartitionView', message: partitionErrorLabel(error, '加载碳卫星格网预览失败。') });
  } finally {
    if (generation === gridPreviewGeneration && gridPreviewScope.isCurrent(request.token)) {
      gridPreviewLoading.value = false;
    }
  }
}

async function loadMap() {
  if (!activeDatasets.value.length) {
    ElMessage.warning('请先选择' + (activeProduct.value?.label || '') + '数据集。');
    return;
  }
  if (activeModule.value === 'carbon') {
    await loadCarbonGridPreview();
    return;
  }
  if (!selectedGeometries.value.length) {
    ElMessage.warning('所选数据集没有可用于地图预览的范围。');
    return;
  }

  const request = gridPreviewScope.begin();
  const generation = ++gridPreviewGeneration;
  const moduleName = activeModule.value;
  const requests = new Map();
  const datasetRowKey = (dataset) => uniqueDatasetSelectionKeys().get(datasetSelectionKey(dataset))
    || String(dataset.dataset_id || '');
  activeDatasets.value.forEach((dataset) => {
    const partition = dataset.partition || {
      grid_type: formModel.value.gridType,
      requested_grid_level: Number(formModel.value.requestedGridLevel),
    };
    (dataset.assets || []).forEach((asset) => {
      const bbox = normalizeBbox(asset.bbox);
      if (!bbox) return;
      const previewCrs = partition.grid_type === 'mgrs'
        ? mgrsPreviewUtmCrs(asset.crs || dataset.crs)
        : null;
      const key = [partition.grid_type, partition.requested_grid_level, bbox.join(','), previewCrs || ''].join(':');
      if (!requests.has(key)) requests.set(key, { partition, bbox, previewCrs, selectionKey: datasetRowKey(dataset) });
    });
  });

  gridPreviewLoading.value = true;
  mapPreviewVisible.value = true;
  try {
    const previewRequests = [...requests.values()].slice(0, 30);
    const settled = await Promise.allSettled(previewRequests.map(({ partition, bbox, previewCrs }) => (
      loadGridPreview(partition, bbox, request.signal, previewCrs)
    )));
    if (generation !== gridPreviewGeneration || !gridPreviewScope.isCurrent(request.token)) return;
    const successful = settled.filter((item) => item.status === 'fulfilled').map((item) => item.value);
    const failures = settled.filter((item) => item.status === 'rejected');
    if (!successful.length && failures.length) throw failures[0].reason;
    const rendered = renderGridCells(successful.flatMap((item) => item.cells));
    const actualCount = successful.reduce((total, item) => total + item.actualCount, 0);
    gridPreviewNotice.value = successful.map((item) => item.notice).find(Boolean) || '';
    const total = actualCount || rendered.total;
    const geometries = rendered.geometries;
    const limited = requests.size > previewRequests.length;
    setModuleGridPreview(moduleName, geometries, {
      limited,
      total,
      displayTotal: rendered.total,
    });
    // 每个数据集的格网单元数直接显示在“已载入数据”面板对应行里，
    // 不再弹全局提示（用户反馈：弹窗会挡住面板且看完即消失）。
    const perDataset = new Map();
    settled.forEach((item, index) => {
      if (item.status !== 'fulfilled') return;
      const key = previewRequests[index].selectionKey;
      const previous = perDataset.get(key) || { total: 0, geometries: [] };
      perDataset.set(key, {
        total: previous.total + item.value.actualCount,
        geometries: [...previous.geometries, ...item.value.cells],
      });
    });
    const counts = {};
    perDataset.forEach((entry, key) => {
      const renderedCells = renderGridCells(entry.geometries);
      counts[key] = entry.total || renderedCells.total;
    });
    cellCountsByDataset.value = mergeCounts(cellCountsByDataset.value, counts);
    if (failures.length) {
      ElMessage.warning(`已加载 ${total} 个格网单元，${failures.length} 个范围加载失败。`);
    }
  } catch (error) {
    if (generation !== gridPreviewGeneration || !gridPreviewScope.isCurrent(request.token)) return;
    notifyApiError(error, { scope: 'PartitionView', message: partitionErrorLabel(error, '加载格网预览失败。') });
  } finally {
    if (generation === gridPreviewGeneration && gridPreviewScope.isCurrent(request.token)) {
      gridPreviewLoading.value = false;
    }
  }
}

function resetGridPreview() {
  gridPreviewScope.cancel();
  gridPreviewGeneration += 1;
  gridPreviewLoading.value = false;
  setModuleGridPreview(activeModule.value, []);
  gridPreviewNotice.value = '';
  // 只清除格网预览；碳卫星足迹由「清除足迹」或切换/重置选择单独清掉。
  cellCountsByDataset.value = {};
}

function refreshGridPreviewForSelection() {
  if (!activeDatasets.value.length) return;
  void loadMap();
}

function updateDatasets(datasets) {
  store.setDatasets(activeModule.value, datasets);
  rememberMapSelection(activeModule.value, datasets);
  mapPreviewVisible.value = true;
  const partitions = datasets
    .filter((dataset) => dataset.data_type === activeModule.value && dataset.partition)
    .map((dataset) => dataset.partition);
  if (partitions.length && partitions.every((partition) => (
    partition.grid_type === partitions[0].grid_type
    && Number(partition.requested_grid_level) === Number(partitions[0].requested_grid_level)
  ))) {
    moduleForms.value[activeModule.value] = {
      gridType: partitions[0].grid_type,
      requestedGridLevel: Number(partitions[0].requested_grid_level),
      workerContainerLimit: moduleForms.value[activeModule.value].workerContainerLimit,
    };
  }
  cancelPreviewRequests();
  setModuleGridPreview(activeModule.value, []);
  gridPreviewNotice.value = '';
  cellCountsByDataset.value = {};
  footprintCountsByDataset.value = {};
  if (activeModule.value === 'carbon') resetCarbonFootprints();
  refreshGridPreviewForSelection();
}

onMounted(() => {
  const pendingSelection = takePartitionSelection();
  if (pendingSelection) queueManagedPartition(pendingSelection);
  const requestedModule = String(router.currentRoute.value.query.module || pendingSelection?.data_type || '');
  if (productModules.some((item) => item.value === requestedModule)
    && visibleModules.value.some((item) => item.value === requestedModule)) activeModule.value = requestedModule;
  const queued = store.datasetsFor(activeModule.value).find((dataset) => dataset.partition);
  if (queued) {
    moduleForms.value[activeModule.value] = {
      gridType: queued.partition.grid_type,
      requestedGridLevel: Number(queued.partition.requested_grid_level),
      workerContainerLimit: moduleForms.value[activeModule.value].workerContainerLimit,
    };
  }
  store.loadBatches();
});
</script>

<template>
  <section>
    <section class="module-nav">
      <div class="container">
        <div class="module-tabs" aria-label="剖分页面导航">
        <button
          v-for="module in visibleModules"
          :key="module.value"
          type="button"
          class="module-tab"
          :class="{ active: activeModule === module.value }"
          :data-testid="'partition-module-' + module.value"
          @click="selectModule(module.value)"
        >
          {{ module.label }}
        </button>
        </div>
      </div>
    </section>

    <main class="main-content-area">
      <div class="container">
        <div class="module-content active">
          <div v-if="activeModule === 'quality'" class="module-page">
            <QualityView embedded />
          </div>

          <div v-else-if="activeModule === 'ingest'" class="module-page">
            <DataManagementView embedded @queue-partition="queueManagedPartition" />
          </div>

          <div v-else class="workspace">
            <div class="workspace-sidebar">
            <GridParameters
              v-model="formModel"
              :loading="store.loading.submit"
              :submit-disabled="!canOperate"
              :data-type-label="activeProduct.label"
              :selected-count="activeBandUnitCount"
              :selected-dataset-count="activeDatasets.length"
              :source-batch-ids="selectedSourceBatchIds"
              @open-datasets="datasetDrawerVisible = true"
              @reset="reset"
              @submit="submit"
            />
            </div>

            <div class="workspace-main">
              <div class="map-panel" aria-label="剖分范围地图">
                <div class="panel-header"><h3>地图</h3></div>
                <div class="map-canvas-wrap">
                  <GlobeMap :geometries="mapGeometries" :zoom="4" />
                  <div class="map-overlay-actions">
                    <div class="map-actions">
                      <el-tag v-for="legend in activeGridLegends" :key="legend.key" size="small" class="grid-legend-tag">
                        <span class="grid-legend-dot" :style="{ backgroundColor: legend.color }" />{{ legend.label }}
                      </el-tag>
                      <el-button data-testid="load-map" size="small" :loading="gridPreviewLoading" @click="loadMap">重新加载格网</el-button>
                      <el-button data-testid="reset-grid" size="small" :icon="ArrowUndoOutline" :disabled="!activeGridGeometries.length && !gridPreviewLoading" @click="resetGridPreview">重置</el-button>
                      <el-tag
                        v-if="gridPreviewNotice"
                        data-testid="grid-preview-truncated"
                        size="small"
                        type="warning"
                      >{{ gridPreviewNotice }}</el-tag>
                      <template v-if="activeModule === 'carbon'">
                        <el-tag size="small" type="warning">{{ activeCarbonFootprints.length }} 个足迹</el-tag>
                        <el-button data-testid="load-carbon-footprints" size="small" :loading="carbonFootprintLoading" @click="loadCarbonFootprints">预览足迹</el-button>
                        <el-button data-testid="reset-carbon-footprints" size="small" :disabled="!activeCarbonFootprints.length" @click="resetCarbonFootprints">清除足迹</el-button>
                      </template>
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </div>

        <el-drawer
          v-if="activeProduct"
          v-model="datasetDrawerVisible"
          :title="activeProduct.label + '待剖分数据队列'"
          size="min(1100px, 94vw)"
          destroy-on-close
          class="partition-data-drawer"
        >
          <BatchAssetsPanel
            :model-value="activeDatasets"
            :data-type-filter="activeModule"
            :data-type-label="activeProduct.label"
            :default-grid-type="formModel.gridType"
            :default-requested-grid-level="Number(formModel.requestedGridLevel)"
            :locked-grid-type="activeModule === 'carbon' ? 'isea4h' : ''"
            :cell-counts="cellCountsByDataset"
            :footprint-counts="footprintCountsByDataset"
            @update:model-value="updateDatasets"
          />
        </el-drawer>

      </div>
    </main>
  </section>
</template>
