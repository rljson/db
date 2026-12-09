// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { hip, rmhsh } from '@rljson/hash';
import { IoMem } from '@rljson/io';
import {
  createLayerTableCfg,
  createSliceIdsTableCfg,
  Layer,
  Rljson,
  SliceIds,
  TableCfg,
} from '@rljson/rljson';

import { beforeAll, describe, expect, it } from 'vitest';

import { createController } from '../../src/controller/controller';
import { LayerController } from '../../src/controller/layer-controller';
import { Db } from '../../src/db';

// Slice ids: 2025 holds a, b, c; 2026 drops b and adds d
const ids2025 = hip<SliceIds>({ add: ['a', 'b', 'c'] });
const ids2026 = hip<SliceIds>({
  base: ids2025._hash as string,
  add: ['d'],
  remove: ['b'],
});

const components = ['a', 'b', 'c', 'c2', 'd'].map((v) => hip<any>({ v }));
const comp = (v: string) =>
  components.find((c) => c.v === v)!._hash as string;

const layerOf = (props: Partial<Layer>): Layer => ({
  sliceIdsTable: 'ids',
  sliceIdsTableRow: ids2025._hash as string,
  componentsTable: 'comps',
  add: {},
  ...props,
});

// Layer 2025 assigns a, b, c
const layer2025 = hip<Layer>(
  layerOf({ add: { a: comp('a'), b: comp('b'), c: comp('c') } }),
);

// Layer 2026 builds on 2025: drops b, changes c, adds d
const layer2026 = hip<Layer>(
  layerOf({
    base: layer2025._hash as string,
    sliceIdsTableRow: ids2026._hash as string,
    add: { c: comp('c2'), d: comp('d') },
    remove: { b: comp('b') },
  }),
);

// A layer without a base on the derived slice ids row
const layerWithoutBase = hip<Layer>(
  layerOf({
    sliceIdsTableRow: ids2026._hash as string,
    add: { a: comp('a'), c: comp('c'), d: comp('d') },
  }),
);

const componentsCfg: TableCfg = {
  key: 'comps',
  type: 'components',
  isHead: false,
  isRoot: false,
  isShared: true,
  columns: [
    { key: '_hash', type: 'string', titleLong: 'Hash', titleShort: 'Hash' },
    { key: 'v', type: 'string', titleLong: 'Value', titleShort: 'Value' },
  ],
};

describe('LayerController.resolveBaseLayer along base chains', () => {
  let controller: LayerController<'lay', Layer>;

  beforeAll(async () => {
    const io = new IoMem();
    await io.init();
    await io.isReady();
    const db = new Db(io);
    for (const cfg of [
      createSliceIdsTableCfg('ids'),
      componentsCfg,
      createLayerTableCfg('lay'),
    ]) {
      await db.core.createTableWithInsertHistory(cfg);
    }
    await db.core.import({
      ids: { _type: 'sliceIds', _data: [ids2025, ids2026] },
      comps: { _type: 'components', _data: components },
      lay: { _type: 'layers', _data: [layer2025, layer2026, layerWithoutBase] },
    } as Rljson);

    controller = (await createController('layers', db.core, 'lay', {
      sliceIdsTable: 'ids',
      sliceIdsTableRow: ids2025._hash as string,
      componentsTable: 'comps',
    })) as LayerController<'lay', Layer>;
  });

  it('resolves a layer without a base', async () => {
    const resolved = await controller.resolveBaseLayer(layer2025);
    expect(resolved.add).toEqual({ a: comp('a'), b: comp('b'), c: comp('c') });
    expect(resolved.sliceIds).toEqual(['a', 'b', 'c']);
  });

  it('drops the slice ids the slice ids row removes', async () => {
    const resolved = await controller.resolveBaseLayer(layer2026);
    expect(resolved.sliceIds).toEqual(['a', 'c', 'd']);
  });

  it('adds, overrides and removes assignments of the base', async () => {
    const resolved = await controller.resolveBaseLayer(layer2026);
    expect(resolved.add).toEqual({ a: comp('a'), c: comp('c2'), d: comp('d') });
  });

  it('resolves the base chain of the slice ids row of a layer', async () => {
    const resolved = await controller.resolveBaseLayer(layerWithoutBase);
    expect(resolved.sliceIds).toEqual(['a', 'c', 'd']);
  });

  it('keeps the keys of the layer equal to its slice ids', async () => {
    for (const layer of [layer2025, layer2026, layerWithoutBase]) {
      const resolved = await controller.resolveBaseLayer(layer);
      expect(Object.keys(resolved.add).sort()).toEqual(
        [...resolved.sliceIds].sort(),
      );
    }
  });

  it('resolves a layer without a hash', async () => {
    const resolved = await controller.resolveBaseLayer(
      rmhsh(layer2026) as Layer,
    );
    expect(resolved.sliceIds).toEqual(['a', 'c', 'd']);
    expect(resolved.add).toEqual({ a: comp('a'), c: comp('c2'), d: comp('d') });
  });

  it('returns the cached result for a hashed layer', async () => {
    const first = await controller.resolveBaseLayer(layer2026);
    const second = await controller.resolveBaseLayer(layer2026);
    expect(second).toBe(first);
  });
});
