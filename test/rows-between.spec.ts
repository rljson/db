// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { hip } from '@rljson/hash';
import { Io, IoMem } from '@rljson/io';
import { Json } from '@rljson/json';
import {
  ColumnCfg,
  createCakeTableCfg,
  createLayerTableCfg,
  createSliceIdsTableCfg,
  Rljson,
  TableCfg,
} from '@rljson/rljson';

import { beforeEach, describe, expect, it } from 'vitest';

import { deriveCake } from '../src/derive';
import { rowsBetween, RowsBetween } from '../src/rows-between';

const column = (key: string, type: ColumnCfg['type']): ColumnCfg => ({
  key,
  type,
  titleLong: key,
  titleShort: key,
});

const cfgs: TableCfg[] = [
  createSliceIdsTableCfg('carIds'),
  {
    key: 'prices',
    type: 'components',
    columns: [column('_hash', 'string'), column('price', 'number')],
    isHead: false,
    isRoot: false,
    isShared: true,
  },
  createLayerTableCfg('priceLayers'),
  createCakeTableCfg('catalogs'),
];

const ref = (row: Json) => (row as { _hash: string })._hash;

let io: Io;

const write = async (table: string, rows: Json[]) => {
  const type = cfgs.find((cfg) => cfg.key === table)!.type;
  const hashed = rows.map((row) => hip(row));
  await io.write({ data: { [table]: { _type: type, _data: hashed } } as any });
  return hashed;
};

/** Table → sorted hashes of an Rljson. */
const hashesOf = (rljson: Rljson) =>
  Object.fromEntries(
    Object.entries(rljson).map(([table, value]) => [
      table,
      ((value as { _data: Json[] })._data.map(ref) as string[]).sort(),
    ]),
  );

let p100: Json, p80: Json, p110: Json, p90: Json;
let catalog2025: Json, catalog2026: Json;
let cars2025: Json, prices2025: Json;

beforeEach(async () => {
  io = new IoMem();
  await io.init();
  await io.isReady();
  for (const tableCfg of cfgs) await io.createOrExtendTable({ tableCfg });

  const [c2025, c2026] = await write('carIds', [
    { add: ['taycan', 'macan'] },
    { add: ['taycan', 'ex90'] },
  ]);
  cars2025 = c2025;
  [p100, p80, p110, p90] = await write('prices', [
    { price: 100 },
    { price: 80 },
    { price: 110 },
    { price: 90 },
  ]);
  const [l2025, l2026] = await write('priceLayers', [
    {
      sliceIdsTable: 'carIds',
      sliceIdsTableRow: ref(c2025),
      componentsTable: 'prices',
      add: { taycan: ref(p100), macan: ref(p80) },
    },
    {
      sliceIdsTable: 'carIds',
      sliceIdsTableRow: ref(c2026),
      componentsTable: 'prices',
      add: { taycan: ref(p110), ex90: ref(p90) },
    },
  ]);
  prices2025 = l2025;
  [catalog2025, catalog2026] = await write('catalogs', [
    {
      sliceIdsTable: 'carIds',
      sliceIdsRow: ref(c2025),
      layers: { priceLayers: ref(l2025) },
    },
    {
      sliceIdsTable: 'carIds',
      sliceIdsRow: ref(c2026),
      layers: { priceLayers: ref(l2026) },
    },
  ]);
});

describe('rowsBetween(io, next, previous)', () => {
  it('returns every row under a ref without a predecessor', async () => {
    const rows = await rowsBetween(io, ref(catalog2025));
    expect(hashesOf(rows)).toEqual({
      catalogs: [ref(catalog2025)],
      carIds: [ref(cars2025)],
      priceLayers: [ref(prices2025)],
      prices: [ref(p100), ref(p80)].sort(),
    });
    expect(rows.catalogs._type).toBe('cakes');
  });

  it('returns only the rows of a derived cake its predecessor lacks', async () => {
    const derived = await deriveCake(
      io,
      'catalogs',
      ref(catalog2025),
      ref(catalog2026),
    );
    await io.write({ data: derived.rows });

    const rows = await rowsBetween(io, derived.ref, ref(catalog2025));

    // The derived cake, slice ids row and layer, and the new prices;
    // the predecessor's rows stay behind
    expect(hashesOf(rows)).toEqual({
      catalogs: [derived.ref],
      carIds: [ref(derived.rows.carIds._data[0])],
      priceLayers: [ref(derived.rows.priceLayers._data[0])],
      prices: [ref(p110), ref(p90)].sort(),
    });
  });

  it('returns nothing for the same ref', async () => {
    const rows = await rowsBetween(io, ref(catalog2025), ref(catalog2025));
    expect(rows).toEqual({});
  });

  it('finds a ref with a prefix', async () => {
    const rows = await new RowsBetween(io).of(
      `catalogs:${ref(catalog2026)}`,
      ref(catalog2025),
    );
    expect(hashesOf(rows).catalogs).toEqual([ref(catalog2026)]);
  });

  it('throws if a ref is in no table', async () => {
    await expect(rowsBetween(io, 'unknown')).rejects.toThrow(
      'RowsBetween: No table of the store has "unknown".',
    );
    await expect(rowsBetween(io, ref(catalog2026), 'unknown')).rejects.toThrow(
      'RowsBetween: No table of the store has "unknown".',
    );
  });

  it('throws if the store lacks rows under the new ref', async () => {
    const [cake] = await write('catalogs', [
      {
        sliceIdsTable: 'carIds',
        sliceIdsRow: 'lost',
        layers: { priceLayers: ref(prices2025) },
      },
    ]);
    await expect(rowsBetween(io, ref(cake), ref(catalog2025))).rejects.toThrow(
      `RowsBetween: The store lacks 1 rows under "${ref(cake)}": carIds/lost`,
    );
  });

  it('ignores rows the predecessor lacks', async () => {
    const [previous] = await write('catalogs', [
      {
        sliceIdsTable: 'carIds',
        sliceIdsRow: 'lost',
        layers: { priceLayers: ref(prices2025) },
      },
    ]);
    const rows = await rowsBetween(io, ref(catalog2025), ref(previous));
    // Its layer brings cars2025 along, so only the cake is new
    expect(hashesOf(rows)).toEqual({ catalogs: [ref(catalog2025)] });
  });
});
