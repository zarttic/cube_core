import { describe, expect, it } from 'vitest';

import { derivedPartitionMethod, gridDefinitions, mgrsPreviewUtmCrs, nativeLevelLabel, recommendedGridLevel } from '@/utils/grid';

describe('grid contract', () => {
  it('exposes only production grids and derives their methods', () => {
    expect(gridDefinitions.map((item) => item.value)).toEqual(['geohash', 'mgrs', 'isea4h']);
    expect(gridDefinitions.map((item) => item.label)).toEqual(['经纬度格网', '平面格网', '六边形格网']);
    expect(derivedPartitionMethod('geohash')).toBe('logical');
    expect(derivedPartitionMethod('mgrs')).toBe('logical');
    expect(derivedPartitionMethod('isea4h')).toBe('entity');
    expect(nativeLevelLabel('mgrs', 3)).toBe('层级 3');
    expect(nativeLevelLabel('geohash', 6)).toBe('层级 6');
    expect(nativeLevelLabel('isea4h', 6)).toBe('层级 6');
  });

  it('recommends a frozen level from the dataset resolution for each grid', () => {
    expect(recommendedGridLevel(10, 'geohash')).toBe(5);
    expect(recommendedGridLevel(10, 'mgrs')).toBe(0);
    expect(recommendedGridLevel(10, 'isea4h')).toBe(6);
    expect(recommendedGridLevel(30, 'isea4h')).toBe(5);
    expect(recommendedGridLevel(100, 'isea4h')).toBe(4);
    expect(recommendedGridLevel(1000, 'isea4h')).toBe(3);
    expect(recommendedGridLevel(1000.001, 'isea4h')).toBe(2);
    expect(recommendedGridLevel(undefined, 'geohash')).toBe(5);
  });

  it('keeps UTM crs codes for MGRS preview and ignores geographic crs', () => {
    expect(mgrsPreviewUtmCrs('EPSG:32648')).toBe('EPSG:32648');
    expect(mgrsPreviewUtmCrs('epsg:32730')).toBe('EPSG:32730');
    expect(mgrsPreviewUtmCrs('32630')).toBe('EPSG:32630');
    expect(mgrsPreviewUtmCrs('EPSG:4326')).toBeNull();
    expect(mgrsPreviewUtmCrs('EPSG:32600')).toBeNull();
    expect(mgrsPreviewUtmCrs('EPSG:3857')).toBeNull();
    expect(mgrsPreviewUtmCrs(null)).toBeNull();
  });
});
