// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { hip } from '@rljson/hash';
import { Io, IoMem } from '@rljson/io';
import { Json } from '@rljson/json';
import {
  Cake,
  ColumnCfg,
  ContentType,
  createCakeTableCfg,
  createLayerTableCfg,
  createSliceIdsTableCfg,
  Layer,
  LayersTable,
  resolveLayer,
  resolveSliceIds,
  Rljson,
  SliceIds,
  SliceIdsTable,
  TableCfg,
} from '@rljson/rljson';

import { beforeEach, describe, expect, it } from 'vitest';

import {
  Derivation,
  deriveCake,
  deriveComponent,
  deriveLayer,
  deriveSliceIds,
} from '../src/derive';
import { rowsBetween } from '../src/rows-between';

// .............................................................................
// Table configs

const column = (
  key: string,
  type: ColumnCfg['type'],
  ref?: { type: ContentType; tableKey: string },
): ColumnCfg => ({ key, type, titleLong: key, titleShort: key, ref });

const componentsCfg = (key: string, columns: ColumnCfg[]): TableCfg => ({
  key,
  type: 'components',
  columns: [column('_hash', 'string'), ...columns],
  isHead: false,
  isRoot: false,
  isShared: true,
});

const cfgs: TableCfg[] = [
  createSliceIdsTableCfg('carIds'),
  componentsCfg('prices', [column('price', 'number')]),
  createLayerTableCfg('priceLayers'),
  componentsCfg('colors', [column('color', 'string')]),
  createLayerTableCfg('colorLayers'),
  createCakeTableCfg('catalogs'),
  componentsCfg('manufacturers', [
    column('name', 'string'),
    column('catalogsRef', 'jsonArray', { type: 'cakes', tableKey: 'catalogs' }),
    column('logoRef', 'string', { type: 'components', tableKey: 'logos' }),
  ]),
  componentsCfg('logos', [
    column('file', 'string'),
    column('styleRef', 'string', { type: 'components', tableKey: 'styles' }),
  ]),
  componentsCfg('styles', [column('font', 'string')]),
  componentsCfg('dealers', [
    column('name', 'string'),
    column('catalogRef', 'json', { type: 'cakes', tableKey: 'catalogs' }),
    column('carsRef', 'string', { type: 'sliceIds', tableKey: 'carIds' }),
    column('pricesRef', 'string', { type: 'layers', tableKey: 'priceLayers' }),
  ]),
  createSliceIdsTableCfg('dealerIds'),
  createLayerTableCfg('dealerLayers'),
  componentsCfg('networks', [
    column('name', 'string'),
    column('dealersRef', 'jsonArray', {
      type: 'components',
      tableKey: 'dealers',
    }),
  ]),
  componentsCfg('regions', [
    column('name', 'string'),
    column('dealerRef', 'string', { type: 'components', tableKey: 'dealers' }),
  ]),
  {
    key: 'catalogRevisions',
    type: 'revisions',
    columns: [
      column('_hash', 'string'),
      column('table', 'string'),
      column('predecessor', 'string'),
      column('successor', 'string'),
      column('timestamp', 'number'),
    ],
    isHead: false,
    isRoot: false,
    isShared: true,
  },
];

// .............................................................................
// Helpers

const ref = (row: Json) => (row as { _hash: string })._hash;

let io: Io;

const write = async (table: string, rows: Json[]) => {
  const type = cfgs.find((cfg) => cfg.key === table)!.type;
  const hashed = rows.map((row) => hip(row));
  await io.write({ data: { [table]: { _type: type, _data: hashed } } as any });
  return hashed;
};

/** Writes the rows a derivation created into the store. */
const store = async (rows: Rljson) => {
  for (const [table, value] of Object.entries(rows)) {
    if (table.startsWith('_')) continue;
    await io.write({ data: { [table]: value } as Rljson });
  }
};

const dump = async <T>(table: string): Promise<T> =>
  (await io.dumpTable({ table }))[table] as T;

const sliceIdsOf = async (hash: string) => {
  const table = await dump<SliceIdsTable>('carIds');
  const row = table._data.find((r) => r._hash === hash)!;
  return resolveSliceIds(table, row);
};

const assignmentsOf = async (table: string, hash: string) => {
  const layers = await dump<LayersTable>(table);
  const row = layers._data.find((r) => r._hash === hash)!;
  return resolveLayer(layers, row);
};

const rowOf = async <T>(table: string, hash: string): Promise<T> => {
  const result = await io.readRows({ table, where: { _hash: hash } });
  return result[table]._data[0] as T;
};

// .............................................................................
// The catalog of 2025 and 2026

let cars2025: SliceIds;
let cars2026: SliceIds;
let price: Record<string, Json>;
let color: Record<string, Json>;
let prices2025: Layer;
let prices2026: Layer;
let colors2025: Layer;
let colors2026: Layer;
let catalog2025: Cake;
let catalog2026: Cake;

beforeEach(async () => {
  io = new IoMem();
  await io.init();
  await io.isReady();
  for (const tableCfg of cfgs) await io.createOrExtendTable({ tableCfg });

  // 2025: taycan, macan, ex30. 2026: macan dropped, ex90 added
  [cars2025, cars2026] = (await write('carIds', [
    { add: ['taycan', 'macan', 'ex30'] },
    { add: ['taycan', 'ex30', 'ex90'] },
  ])) as SliceIds[];

  const prices = await write('prices', [
    { price: 100 },
    { price: 80 },
    { price: 40 },
    { price: 110 },
    { price: 90 },
  ]);
  price = {
    p100: prices[0],
    p80: prices[1],
    p40: prices[2],
    p110: prices[3],
    p90: prices[4],
  };

  const colors = await write('colors', [{ color: 'red' }, { color: 'blue' }]);
  color = { red: colors[0], blue: colors[1] };

  // Both years written whole, as a generator writes them
  [prices2025, prices2026] = (await write('priceLayers', [
    {
      sliceIdsTable: 'carIds',
      sliceIdsTableRow: ref(cars2025),
      componentsTable: 'prices',
      add: {
        taycan: ref(price.p100),
        macan: ref(price.p80),
        ex30: ref(price.p40),
      },
    },
    {
      sliceIdsTable: 'carIds',
      sliceIdsTableRow: ref(cars2026),
      componentsTable: 'prices',
      add: {
        taycan: ref(price.p110),
        ex30: ref(price.p40),
        ex90: ref(price.p90),
      },
    },
  ])) as Layer[];

  [colors2025, colors2026] = (await write('colorLayers', [
    {
      sliceIdsTable: 'carIds',
      sliceIdsTableRow: ref(cars2025),
      componentsTable: 'colors',
      add: {
        taycan: ref(color.red),
        macan: ref(color.red),
        ex30: ref(color.blue),
      },
    },
    {
      sliceIdsTable: 'carIds',
      sliceIdsTableRow: ref(cars2026),
      componentsTable: 'colors',
      add: {
        taycan: ref(color.red),
        ex30: ref(color.blue),
        ex90: ref(color.blue),
      },
    },
  ])) as Layer[];

  [catalog2025, catalog2026] = (await write('catalogs', [
    {
      sliceIdsTable: 'carIds',
      sliceIdsRow: ref(cars2025),
      layers: { priceLayers: ref(prices2025), colorLayers: ref(colors2025) },
      id: 'porsche-2025',
    },
    {
      sliceIdsTable: 'carIds',
      sliceIdsRow: ref(cars2026),
      layers: { priceLayers: ref(prices2026), colorLayers: ref(colors2026) },
      id: 'porsche-2026',
    },
  ])) as Cake[];
});

// .............................................................................

describe('deriveSliceIds', () => {
  it('writes only the added and removed slice ids', async () => {
    const derived = await deriveSliceIds(
      io,
      'carIds',
      ref(cars2025),
      ref(cars2026),
    );
    const row = derived.rows.carIds._data[0] as SliceIds;

    expect(row).toMatchObject({
      base: ref(cars2025),
      add: ['ex90'],
      remove: ['macan'],
    });
    expect(derived.ref).toBe(row._hash);

    await store(derived.rows);
    expect((await sliceIdsOf(derived.ref)).sort()).toEqual([
      'ex30',
      'ex90',
      'taycan',
    ]);
  });

  it('writes no remove if nothing is removed', async () => {
    const [more] = await write('carIds', [
      { add: ['taycan', 'macan', 'ex30', 'ex90'] },
    ]);
    const derived = await deriveSliceIds(
      io,
      'carIds',
      ref(cars2025),
      ref(more),
    );
    expect(derived.rows.carIds._data[0]).not.toHaveProperty('remove');
  });

  it('returns the predecessor if the slice ids are the same', async () => {
    const [reordered] = await write('carIds', [
      { add: ['ex30', 'macan', 'taycan'] },
    ]);
    const derived = await deriveSliceIds(
      io,
      'carIds',
      ref(cars2025),
      ref(reordered),
    );
    expect(derived.ref).toBe(ref(cars2025));
    expect(derived.rows).toEqual({});
  });

  it('returns the predecessor for the same ref', async () => {
    const derived = await deriveSliceIds(
      io,
      'carIds',
      ref(cars2025),
      ref(cars2025),
    );
    expect(derived.ref).toBe(ref(cars2025));
  });

  it('resolves a predecessor that is derived itself', async () => {
    const first = await deriveSliceIds(
      io,
      'carIds',
      ref(cars2025),
      ref(cars2026),
    );
    await store(first.rows);
    const [cars2027] = await write('carIds', [{ add: ['taycan', 'macan'] }]);

    const second = await deriveSliceIds(io, 'carIds', first.ref, ref(cars2027));
    expect(second.rows.carIds._data[0]).toMatchObject({
      base: first.ref,
      add: ['macan'],
      remove: ['ex30', 'ex90'],
    });
  });

  it('throws if a row is missing', async () => {
    await expect(
      deriveSliceIds(io, 'carIds', 'missing', ref(cars2026)),
    ).rejects.toThrow(
      'Derivation: The table "carIds" has no row with hash "missing".',
    );
  });
});

// .............................................................................

describe('deriveLayer', () => {
  it('writes the new, changed and removed assignments', async () => {
    const derived = await deriveLayer(
      io,
      'priceLayers',
      ref(prices2025),
      ref(prices2026),
    );
    const layer = derived.rows.priceLayers._data[0] as Layer;
    const cars = derived.rows.carIds._data[0] as SliceIds;

    expect(layer.base).toBe(ref(prices2025));
    expect(layer.sliceIdsTableRow).toBe(cars._hash);
    expect(layer.add).toMatchObject({
      taycan: ref(price.p110),
      ex90: ref(price.p90),
    });
    expect(
      Object.keys(layer.add)
        .filter((k) => !k.startsWith('_'))
        .sort(),
    ).toEqual(['ex90', 'taycan']);
    expect(
      Object.keys(layer.remove!).filter((k) => !k.startsWith('_')),
    ).toEqual(['macan']);
  });

  it('resolves to the assignments of the new layer', async () => {
    const derived = await deriveLayer(
      io,
      'priceLayers',
      ref(prices2025),
      ref(prices2026),
    );
    await store(derived.rows);
    expect(await assignmentsOf('priceLayers', derived.ref)).toEqual(
      await assignmentsOf('priceLayers', ref(prices2026)),
    );
  });

  it('returns the predecessor if nothing changed', async () => {
    const [copy] = await write('priceLayers', [
      {
        ...prices2025,
        _hash: undefined,
        add: {
          ex30: ref(price.p40),
          macan: ref(price.p80),
          taycan: ref(price.p100),
        },
      },
    ]);
    const derived = await deriveLayer(
      io,
      'priceLayers',
      ref(prices2025),
      ref(copy),
    );
    expect(derived.ref).toBe(ref(prices2025));
    expect(derived.rows).toEqual({});
  });

  it('returns the predecessor if the new layer means the same', async () => {
    // A layer on top of 2025 that adds nothing has another hash
    const [same] = await write('priceLayers', [
      { ...prices2025, _hash: undefined, base: ref(prices2025), add: {} },
    ]);
    const derived = await deriveLayer(
      io,
      'priceLayers',
      ref(prices2025),
      ref(same),
    );
    expect(derived.ref).toBe(ref(prices2025));
    expect(derived.rows).toEqual({});
  });

  it('derives a layer whose slice ids changed only', async () => {
    const [cars] = await write('carIds', [
      { add: ['taycan', 'macan', 'ex30', 'xc40'] },
    ]);
    const [layer] = await write('priceLayers', [
      { ...prices2025, _hash: undefined, sliceIdsTableRow: ref(cars) },
    ]);
    const derived = await deriveLayer(
      io,
      'priceLayers',
      ref(prices2025),
      ref(layer),
    );
    const row = derived.rows.priceLayers._data[0] as Layer;
    expect(row.base).toBe(ref(prices2025));
    expect(row).not.toHaveProperty('remove');
  });

  it('takes the new layer over if its tables differ', async () => {
    const [other] = await write('priceLayers', [
      { ...prices2026, _hash: undefined, componentsTable: 'colors' },
    ]);
    const derived = await deriveLayer(
      io,
      'priceLayers',
      ref(prices2025),
      ref(other),
    );
    expect(derived.ref).toBe(ref(other));
    expect(derived.rows).toEqual({});
  });
});

// .............................................................................

describe('deriveCake', () => {
  describe('with a slice id that starts with _', () => {
    let polo2025: Cake;
    let polo2026: Cake;

    beforeEach(async () => {
      const [cars] = await write('carIds', [{ add: ['golf', '_polo'] }]);
      const [p2025, p2026] = await write('priceLayers', [
        {
          sliceIdsTable: 'carIds',
          sliceIdsTableRow: ref(cars),
          componentsTable: 'prices',
          add: { golf: ref(price.p100), _polo: ref(price.p80) },
        },
        {
          sliceIdsTable: 'carIds',
          sliceIdsTableRow: ref(cars),
          componentsTable: 'prices',
          add: { golf: ref(price.p100), _polo: ref(price.p90) },
        },
      ]);
      [polo2025, polo2026] = (await write('catalogs', [
        {
          sliceIdsTable: 'carIds',
          sliceIdsRow: ref(cars),
          layers: { priceLayers: ref(p2025) },
          id: 'vw-2025',
        },
        {
          sliceIdsTable: 'carIds',
          sliceIdsRow: ref(cars),
          layers: { priceLayers: ref(p2026) },
          id: 'vw-2026',
        },
      ])) as Cake[];
    });

    it('derives the change of that slice id', async () => {
      const derived = await deriveCake(
        io,
        'catalogs',
        ref(polo2025),
        ref(polo2026),
      );
      await store(derived.rows);
      const layer = derived.rows.priceLayers._data[0] as Layer;

      expect(layer.add).toEqual({
        _polo: ref(price.p90),
        _hash: expect.any(String),
      });
      expect(await assignmentsOf('priceLayers', ref(layer))).toEqual({
        golf: ref(price.p100),
        _polo: ref(price.p90),
      });
    });

    it('lists its new component among the rows between both versions', async () => {
      const derived = await deriveCake(
        io,
        'catalogs',
        ref(polo2025),
        ref(polo2026),
      );
      await store(derived.rows);
      const between = await rowsBetween(io, derived.ref, ref(polo2025));

      expect(between.prices._data.map(ref)).toEqual([ref(price.p90)]);
    });
  });

  it('derives the slice ids and every layer once', async () => {
    const derived = await deriveCake(
      io,
      'catalogs',
      ref(catalog2025),
      ref(catalog2026),
    );

    expect(derived.rows.carIds._data).toHaveLength(1);
    expect(derived.rows.priceLayers._data).toHaveLength(1);
    expect(derived.rows.colorLayers._data).toHaveLength(1);

    const cake = derived.rows.catalogs._data[0] as Cake;
    const cars = ref(derived.rows.carIds._data[0]);
    expect(cake.sliceIdsRow).toBe(cars);
    expect(cake.id).toBe('porsche-2026');
    expect((derived.rows.priceLayers._data[0] as Layer).sliceIdsTableRow).toBe(
      cars,
    );
    expect((derived.rows.colorLayers._data[0] as Layer).sliceIdsTableRow).toBe(
      cars,
    );
  });

  it('resolves to the data of the new cake', async () => {
    const derived = await deriveCake(
      io,
      'catalogs',
      ref(catalog2025),
      ref(catalog2026),
    );
    await store(derived.rows);
    const cake = await rowOf<Cake>('catalogs', derived.ref);

    expect((await sliceIdsOf(cake.sliceIdsRow)).sort()).toEqual(
      (await sliceIdsOf(catalog2026.sliceIdsRow)).sort(),
    );
    for (const table of ['priceLayers', 'colorLayers']) {
      expect(await assignmentsOf(table, cake.layers[table])).toEqual(
        await assignmentsOf(table, catalog2026.layers[table]),
      );
    }
  });

  it('keeps an unchanged layer and takes a new one over', async () => {
    // Same colors as 2025, and a layer the predecessor does not have
    const [extra] = await write('colorLayers', [
      {
        ...colors2025,
        _hash: undefined,
        add: {
          taycan: ref(color.blue),
          macan: ref(color.blue),
          ex30: ref(color.blue),
        },
      },
    ]);
    const [cake] = await write('catalogs', [
      {
        sliceIdsTable: 'carIds',
        sliceIdsRow: ref(cars2025),
        layers: { priceLayers: ref(prices2025), colorLayers: ref(extra) },
      },
    ]);
    const [previous] = await write('catalogs', [
      {
        sliceIdsTable: 'carIds',
        sliceIdsRow: ref(cars2025),
        layers: { priceLayers: ref(prices2025) },
      },
    ]);

    const derived = await deriveCake(io, 'catalogs', ref(previous), ref(cake));
    const row = derived.rows.catalogs._data[0] as Cake;
    expect(row.layers.priceLayers).toBe(ref(prices2025));
    expect(row.layers.colorLayers).toBe(ref(extra));
  });

  it('returns the predecessor if the derived cake equals it', async () => {
    const [copy] = await write('catalogs', [
      {
        ...catalog2025,
        _hash: undefined,
        layers: { colorLayers: ref(colors2025), priceLayers: ref(prices2025) },
      },
    ]);
    const derived = await deriveCake(
      io,
      'catalogs',
      ref(catalog2025),
      ref(copy),
    );
    expect(derived.ref).toBe(ref(catalog2025));
  });

  it('returns the predecessor if the new cake means the same', async () => {
    const [same] = await write('priceLayers', [
      { ...prices2025, _hash: undefined, base: ref(prices2025), add: {} },
    ]);
    const [cake] = await write('catalogs', [
      {
        ...catalog2025,
        _hash: undefined,
        layers: { priceLayers: ref(same), colorLayers: ref(colors2025) },
      },
    ]);
    const derived = await deriveCake(
      io,
      'catalogs',
      ref(catalog2025),
      ref(cake),
    );
    expect(derived.ref).toBe(ref(catalog2025));
  });

  it('checks only the layers on the slice ids row of the cake', async () => {
    // A color layer on its own slice ids row, new in the cake
    const [cars] = await write('carIds', [{ add: ['taycan'] }]);
    const [colors] = await write('colorLayers', [
      {
        ...colors2026,
        _hash: undefined,
        sliceIdsTableRow: ref(cars),
        add: { taycan: ref(color.red) },
      },
    ]);
    const [cake] = await write('catalogs', [
      {
        ...catalog2026,
        _hash: undefined,
        layers: { priceLayers: ref(prices2026), colorLayers: ref(colors) },
      },
    ]);
    const [previous] = await write('catalogs', [
      {
        ...catalog2025,
        _hash: undefined,
        layers: { priceLayers: ref(prices2025) },
      },
    ]);
    const derived = await deriveCake(io, 'catalogs', ref(previous), ref(cake));
    const row = derived.rows.catalogs._data[0] as Cake;
    expect(row.layers.colorLayers).toBe(ref(colors));
  });

  it('takes the new cake over if its slice ids table differs', async () => {
    const [other] = await write('catalogs', [
      { ...catalog2026, _hash: undefined, sliceIdsTable: 'otherIds' },
    ]);
    const derived = await deriveCake(
      io,
      'catalogs',
      ref(catalog2025),
      ref(other),
    );
    expect(derived.ref).toBe(ref(other));
  });

  it('throws if a layer does not assign the slice ids of the cake', async () => {
    // The price layer of 2026 misses ex90
    const [sparse] = await write('priceLayers', [
      {
        ...prices2026,
        _hash: undefined,
        add: { taycan: ref(price.p110), ex30: ref(price.p40) },
      },
    ]);
    const [cake] = await write('catalogs', [
      {
        ...catalog2026,
        _hash: undefined,
        layers: { priceLayers: ref(sparse) },
      },
    ]);
    await expect(
      deriveCake(io, 'catalogs', ref(catalog2025), ref(cake)),
    ).rejects.toThrow('does not assign the slice ids of its cake');
  });
});

// .............................................................................

describe('deriveComponent', () => {
  it('derives the cakes in a list of references through the revisions', async () => {
    const [other2025] = await write('catalogs', [
      { ...catalog2025, _hash: undefined, id: 'volvo-2025' },
    ]);
    const [porsche, porscheNext] = await write('manufacturers', [
      { name: 'Porsche', catalogsRef: [ref(other2025), ref(catalog2025)] },
      { name: 'Porsche', catalogsRef: [ref(catalog2026), ref(other2025)] },
    ]);
    await write('catalogRevisions', [
      {
        table: 'catalogs',
        predecessor: ref(catalog2025),
        successor: ref(catalog2026),
        timestamp: 1,
      },
      {
        table: 'other',
        predecessor: ref(other2025),
        successor: ref(catalog2026),
        timestamp: 1,
      },
    ]);

    const derived = await deriveComponent(
      io,
      'manufacturers',
      ref(porsche),
      ref(porscheNext),
    );
    const row = derived.rows.manufacturers._data[0] as {
      catalogsRef: string[];
    };
    const cake = ref(derived.rows.catalogs._data[0]);

    expect(row.catalogsRef).toEqual([cake, ref(other2025)]);
    expect(derived.ref).toBe(ref(row));
  });

  describe('pairs a list of references by slice id', () => {
    let dealer2025: Json;
    let dealer2026: Json;
    let other: Json;
    let dealerIds: Json;

    beforeEach(async () => {
      [dealer2025, dealer2026, other] = await write('dealers', [
        { name: 'A', pricesRef: ref(prices2025) },
        { name: 'A', pricesRef: ref(prices2026) },
        { name: 'B', pricesRef: ref(prices2026) },
      ]);
      [dealerIds] = await write('dealerIds', [
        { add: ['berlin', 'hamburg', 'munich'] },
      ]);
    });

    const layer = (add: Record<string, string>) => ({
      sliceIdsTable: 'dealerIds',
      sliceIdsTableRow: ref(dealerIds),
      componentsTable: 'dealers',
      add,
    });

    const network = async (before: Json[], after: Json[]) => {
      const [a, b] = await write('networks', [
        { name: 'N', dealersRef: before.map(ref) },
        { name: 'N', dealersRef: after.map(ref) },
      ]);
      return deriveComponent(io, 'networks', ref(a), ref(b));
    };

    it('derives the entry with the same slice id, without revisions', async () => {
      await write('dealerLayers', [
        layer({ berlin: ref(dealer2025), hamburg: ref(dealer2025) }),
        layer({ munich: ref(other), berlin: ref(dealer2026) }),
      ]);

      const derived = await network([other, dealer2025], [dealer2026]);
      const row = derived.rows.networks._data[0] as { dealersRef: string[] };
      const dealer = await (async () => {
        await store(derived.rows);
        return rowOf<{ pricesRef: string }>('dealers', row.dealersRef[0]);
      })();
      const prices = await rowOf<Layer>('priceLayers', dealer.pricesRef);

      expect(row.dealersRef[0]).not.toBe(ref(dealer2026));
      expect(prices.base).toBe(ref(prices2025));
    });

    it('derives the entry with the same slice id that starts with _', async () => {
      const [underscoreIds] = await write('dealerIds', [
        { add: ['_berlin', '_hamburg', 'munich'] },
      ]);
      await write('dealerLayers', [
        {
          ...layer({ _berlin: ref(dealer2025), _hamburg: ref(dealer2025) }),
          sliceIdsTableRow: ref(underscoreIds),
        },
        {
          ...layer({ munich: ref(other), _berlin: ref(dealer2026) }),
          sliceIdsTableRow: ref(underscoreIds),
        },
      ]);

      const derived = await network([other, dealer2025], [dealer2026]);
      const row = derived.rows.networks._data[0] as { dealersRef: string[] };
      await store(derived.rows);
      const dealer = await rowOf<{ pricesRef: string }>(
        'dealers',
        row.dealersRef[0],
      );
      const prices = await rowOf<Layer>('priceLayers', dealer.pricesRef);

      expect(prices.base).toBe(ref(prices2025));
    });

    it('prefers the slice id over a revision row', async () => {
      await write('dealerLayers', [
        layer({ berlin: ref(dealer2025), munich: ref(other) }),
        layer({ berlin: ref(dealer2026) }),
      ]);
      await write('catalogRevisions', [
        {
          table: 'dealers',
          predecessor: ref(other),
          successor: ref(dealer2026),
          timestamp: 1,
        },
      ]);

      // Paired with B through the revision, nothing would change: B has the
      // prices of 2026 already
      const derived = await network([other, dealer2025], [dealer2026]);
      const row = derived.rows.networks._data[0] as { dealersRef: string[] };

      expect(row.dealersRef[0]).not.toBe(ref(dealer2026));
    });

    it('derives the entry that names the same slice ids itself', async () => {
      // No layer and no revision: the entries carry their slice ids
      const [a, b] = await write('networks', [
        {
          name: 'N',
          dealersRef: [
            { ref: ref(other), sliceIds: ['munich'] },
            { ref: ref(dealer2025), sliceIds: ['berlin'] },
          ],
        },
        {
          name: 'N',
          dealersRef: [{ ref: ref(dealer2026), sliceIds: ['berlin'] }],
        },
      ]);

      const derived = await deriveComponent(io, 'networks', ref(a), ref(b));
      const row = derived.rows.networks._data[0] as {
        dealersRef: { ref: string; sliceIds: string[] }[];
      };
      await store(derived.rows);
      const dealer = await rowOf<{ pricesRef: string }>(
        'dealers',
        row.dealersRef[0]!.ref,
      );
      const prices = await rowOf<Layer>('priceLayers', dealer.pricesRef);

      expect(row.dealersRef[0]!.sliceIds).toEqual(['berlin']);
      expect(row.dealersRef[0]!.ref).not.toBe(ref(dealer2026));
      expect(prices.base).toBe(ref(prices2025));
    });

    it('ignores slice ids that are not a list of strings', async () => {
      const [a, b] = await write('networks', [
        {
          name: 'N',
          dealersRef: [
            { ref: ref(dealer2025), sliceIds: 'berlin' },
            { ref: 7, sliceIds: ['berlin'] },
            { ref: ref(other), sliceIds: [1] },
          ],
        },
        {
          name: 'N',
          dealersRef: [{ ref: ref(dealer2026), sliceIds: ['berlin', 2] }],
        },
      ]);

      const derived = await deriveComponent(io, 'networks', ref(a), ref(b));

      expect(derived.rows).toEqual({});
    });

    it('takes an entry over whose slice ids are new', async () => {
      await write('dealerLayers', [
        layer({ berlin: ref(dealer2025) }),
        layer({ munich: ref(dealer2026) }),
      ]);

      const derived = await network([dealer2025], [dealer2026]);

      expect(derived.rows).toEqual({});
    });
  });

  it('takes a reference without a predecessor over', async () => {
    const [porsche, porscheNext] = await write('manufacturers', [
      { name: 'Porsche', catalogsRef: [ref(catalog2025)] },
      { name: 'Porsche', catalogsRef: [ref(catalog2026)] },
    ]);
    const derived = await deriveComponent(
      io,
      'manufacturers',
      ref(porsche),
      ref(porscheNext),
    );
    expect(derived.ref).toBe(ref(porscheNext));
    expect(derived.rows).toEqual({});
  });

  it('derives references in objects with a ref', async () => {
    const [before, after] = await write('dealers', [
      { name: 'A', catalogRef: { ref: ref(catalog2025) } },
      { name: 'A', catalogRef: { ref: ref(catalog2026) } },
    ]);
    const derived = await deriveComponent(
      io,
      'dealers',
      ref(before),
      ref(after),
    );
    const row = derived.rows.dealers._data[0] as {
      catalogRef: { ref: string };
    };
    expect(row.catalogRef.ref).toBe(ref(derived.rows.catalogs._data[0]));
  });

  it('derives references to slice ids and layers', async () => {
    const [before, after] = await write('dealers', [
      { name: 'A', carsRef: ref(cars2025), pricesRef: ref(prices2025) },
      { name: 'A', carsRef: ref(cars2026), pricesRef: ref(prices2026) },
    ]);
    const derived = await deriveComponent(
      io,
      'dealers',
      ref(before),
      ref(after),
    );
    const row = derived.rows.dealers._data[0] as {
      carsRef: string;
      pricesRef: string;
    };
    expect(row.carsRef).toBe(ref(derived.rows.carIds._data[0]));
    expect(row.pricesRef).toBe(ref(derived.rows.priceLayers._data[0]));
  });

  it('takes plain child components over, at any depth', async () => {
    // manufacturer → logo → style: only the style changed
    const [style1, style2] = await write('styles', [
      { font: 'Arial' },
      { font: 'Futura' },
    ]);
    const [logo1, logo2] = await write('logos', [
      { file: 'logo.svg', styleRef: ref(style1) },
      { file: 'logo.svg', styleRef: ref(style2) },
    ]);
    const [before, after] = await write('manufacturers', [
      { name: 'Porsche', catalogsRef: [], logoRef: ref(logo1) },
      { name: 'Porsche', catalogsRef: [], logoRef: ref(logo2) },
    ]);

    // Components are not derived: no layer below, nothing new
    const derived = await deriveComponent(
      io,
      'manufacturers',
      ref(before),
      ref(after),
    );
    expect(derived.ref).toBe(ref(after));
    expect(derived.rows).toEqual({});
  });

  it('calls itself for child components and derives the layers below', async () => {
    // region → dealer → catalog: the catalog changed two levels down
    const [dealer1, dealer2] = await write('dealers', [
      { name: 'A', catalogRef: { ref: ref(catalog2025) } },
      { name: 'A', catalogRef: { ref: ref(catalog2026) } },
    ]);
    const [before, after] = await write('regions', [
      { name: 'North', dealerRef: ref(dealer1) },
      { name: 'North', dealerRef: ref(dealer2) },
    ]);

    const derivation = new Derivation(io);
    const derivedRef = await derivation.component(
      'regions',
      ref(before),
      ref(after),
    );
    const rows = derivation.rows();

    const cake = ref(rows.catalogs._data[0]);
    const dealer = rows.dealers._data[0] as { catalogRef: { ref: string } };
    const region = rows.regions._data[0] as { dealerRef: string };
    expect(dealer.catalogRef.ref).toBe(cake);
    expect(region.dealerRef).toBe(ref(dealer));
    expect(derivedRef).toBe(ref(region));

    // The same pair again gives the same ref and no new rows
    expect(await derivation.component('regions', ref(before), ref(after))).toBe(
      derivedRef,
    );
    expect(derivation.rows().catalogs._data).toHaveLength(1);
  });

  it('takes unchanged children over as they are', async () => {
    const [before, after] = await write('manufacturers', [
      { name: 'Porsche', catalogsRef: [ref(catalog2025)] },
      { name: 'Porsche AG', catalogsRef: [ref(catalog2025)] },
    ]);
    const derived = await deriveComponent(
      io,
      'manufacturers',
      ref(before),
      ref(after),
    );
    expect(derived.ref).toBe(ref(after));
    expect(derived.rows).toEqual({});
  });

  it('returns the predecessor for the same ref', async () => {
    const derived = await deriveComponent(
      io,
      'catalogs',
      ref(catalog2025),
      ref(catalog2025),
    );
    expect(derived.ref).toBe(ref(catalog2025));
  });

  it('derives cakes, layers and slice ids directly', async () => {
    expect(
      (
        await deriveComponent(
          io,
          'catalogs',
          ref(catalog2025),
          ref(catalog2026),
        )
      ).rows,
    ).toHaveProperty('catalogs');
    expect(
      (
        await deriveComponent(
          io,
          'priceLayers',
          ref(prices2025),
          ref(prices2026),
        )
      ).rows,
    ).toHaveProperty('priceLayers');
    expect(
      (await deriveComponent(io, 'carIds', ref(cars2025), ref(cars2026))).rows,
    ).toHaveProperty('carIds');
  });

  it('takes rows of other content types over', async () => {
    const derived = await deriveComponent(io, 'revisions', 'a', 'b');
    expect(derived.ref).toBe('b');
  });

  it('takes components without reference columns over', async () => {
    const derived = await deriveComponent(
      io,
      'prices',
      ref(price.p100),
      ref(price.p110),
    );
    expect(derived.ref).toBe(ref(price.p110));
  });

  it('takes a reference over that the predecessor lacks', async () => {
    const [before, after] = await write('dealers', [
      { name: 'A' },
      {
        name: 'A',
        carsRef: ref(cars2026),
        catalogRef: { ref: ref(catalog2026) },
      },
    ]);
    const derived = await deriveComponent(
      io,
      'dealers',
      ref(before),
      ref(after),
    );
    expect(derived.ref).toBe(ref(after));
  });

  it('keeps entries of a list that are no refs', async () => {
    const [before, after] = await write('manufacturers', [
      { name: 'P', catalogsRef: [ref(catalog2025)] },
      { name: 'P', catalogsRef: [{ ref: ref(catalog2026) }, 7] },
    ]);
    await write('catalogRevisions', [
      {
        table: 'catalogs',
        predecessor: ref(catalog2025),
        successor: ref(catalog2026),
        timestamp: 1,
      },
    ]);
    const derived = await deriveComponent(
      io,
      'manufacturers',
      ref(before),
      ref(after),
    );
    const row = derived.rows.manufacturers._data[0] as {
      catalogsRef: unknown[];
    };
    expect(row.catalogsRef[0]).toMatchObject({
      ref: ref(derived.rows.catalogs._data[0]),
    });
    expect(row.catalogsRef[1]).toBe(7);
  });

  it('keeps a paired entry that cannot be derived', async () => {
    // The successor is on another slice ids table: it travels whole
    const [other] = await write('catalogs', [
      { ...catalog2026, _hash: undefined, sliceIdsTable: 'otherIds' },
    ]);
    const [before, after] = await write('manufacturers', [
      { name: 'P', catalogsRef: [ref(catalog2025)] },
      { name: 'P', catalogsRef: [ref(other)] },
    ]);
    const [dealer1, dealer2] = await write('dealers', [
      { name: 'A', catalogRef: { ref: ref(catalog2025) } },
      { name: 'A', catalogRef: { ref: ref(other) } },
    ]);
    await write('catalogRevisions', [
      {
        table: 'catalogs',
        predecessor: ref(catalog2025),
        successor: ref(other),
        timestamp: 1,
      },
    ]);

    expect(
      (await deriveComponent(io, 'manufacturers', ref(before), ref(after))).ref,
    ).toBe(ref(after));
    expect(
      (await deriveComponent(io, 'dealers', ref(dealer1), ref(dealer2))).ref,
    ).toBe(ref(dealer2));
  });

  it('ignores a revision whose predecessor is not in the old list', async () => {
    const [before, after] = await write('manufacturers', [
      { name: 'P', catalogsRef: [ref(catalog2025)] },
      { name: 'P', catalogsRef: [ref(catalog2026)] },
    ]);
    await write('catalogRevisions', [
      {
        table: 'catalogs',
        predecessor: 'elsewhere',
        successor: ref(catalog2026),
        timestamp: 1,
      },
    ]);
    const derived = await deriveComponent(
      io,
      'manufacturers',
      ref(before),
      ref(after),
    );
    expect(derived.ref).toBe(ref(after));
  });

  it('collects several rows of one table', async () => {
    const [cars2027] = await write('carIds', [{ add: ['taycan'] }]);
    const derivation = new Derivation(io);
    await derivation.sliceIds('carIds', ref(cars2025), ref(cars2026));
    await derivation.sliceIds('carIds', ref(cars2025), ref(cars2027));
    expect(derivation.rows().carIds._data).toHaveLength(2);
  });

  it('reads the newest version of a table config', async () => {
    await io.createOrExtendTable({
      tableCfg: componentsCfg('prices', [
        column('price', 'number'),
        column('currency', 'string'),
      ]),
    });
    const derived = await deriveComponent(
      io,
      'prices',
      ref(price.p100),
      ref(price.p110),
    );
    expect(derived.ref).toBe(ref(price.p110));
  });

  it('takes a list over if the predecessor has none', async () => {
    const [before, after] = await write('manufacturers', [
      { name: 'P' },
      { name: 'P', catalogsRef: [ref(catalog2026)] },
    ]);
    const derived = await deriveComponent(
      io,
      'manufacturers',
      ref(before),
      ref(after),
    );
    expect(derived.ref).toBe(ref(after));
  });
});
