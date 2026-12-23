// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { hip } from '@rljson/hash';
import { Io, IoMem } from '@rljson/io';
import {
  createLayerTableCfg,
  createSliceIdsTableCfg,
  InsertHistoryRow,
  Layer,
  Route,
  SliceIds,
  TableCfg,
} from '@rljson/rljson';

import { beforeEach, describe, expect, it } from 'vitest';

import { Db } from '../../src/db';
import { deriveLayer, deriveSliceIds } from '../../src/derive';
import { inject } from '../../src/tools/inject';
import { isolate } from '../../src/tools/isolate';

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

const refOf = (row: object) => (row as { _hash: string })._hash;

const [compA, compB] = ['a', 'b'].map((v) => hip<any>({ v }));

// Rows stored in the old form, with an empty remove
const oldIds = hip<SliceIds>({ add: ['a', 'b'], remove: [] });
const oldLayer = hip<Layer>({
  sliceIdsTable: 'ids',
  sliceIdsTableRow: refOf(oldIds),
  componentsTable: 'comps',
  add: { a: refOf(compA), b: refOf(compB) },
  remove: {},
});

describe('one form for add and remove', () => {
  let io: Io;
  let db: Db;

  beforeEach(async () => {
    io = new IoMem();
    await io.init();
    await io.isReady();
    db = new Db(io);
    for (const cfg of [
      createSliceIdsTableCfg('ids'),
      componentsCfg,
      createLayerTableCfg('lay'),
    ]) {
      await db.core.createTableWithInsertHistory(cfg);
    }
    // Written past the validation, as rows that are stored already
    await io.write({
      data: {
        ids: { _type: 'sliceIds', _data: [oldIds] },
        comps: { _type: 'components', _data: [compA, compB] },
        lay: { _type: 'layers', _data: [oldLayer] },
      } as any,
    });
  });

  const rowOf = async (table: string, ref: string) =>
    (await db.core.readRow(table, ref))[table]._data[0] as any;

  const rowCount = async (table: string) =>
    (await db.core.dumpTable(table))[table]._data.length;

  const layerValue = (props: object) => ({
    base: refOf(oldLayer),
    sliceIdsTable: 'ids',
    sliceIdsTableRow: refOf(oldIds),
    componentsTable: 'comps',
    ...props,
  });

  describe('Db.insert()', () => {
    it('writes a layer without an empty remove', async () => {
      const route = Route.fromFlat('/lay');
      const { tree, cell } = await db.get(route, {});
      const path = cell[0].path[0];
      inject(tree, path, layerValue({ add: { a: refOf(compB) } }));
      const [row] = (await db.insert(
        route,
        isolate(tree, path),
      )) as InsertHistoryRow<any>[];
      const layer = await rowOf('lay', row.layRef as string);
      expect(layer.add.a).toBe(refOf(compB));
      expect(layer.remove ?? null).toBeNull();
    });
  });

  describe('LayerController.insert()', () => {
    const insert = async (command: 'add' | 'remove', value: object) => {
      const controller = await db.getController('lay');
      const [row] = await controller.insert(command, value as any);
      return row.layRef as string;
    };

    it('leaves out an empty remove given with an add', async () => {
      const ref = await insert(
        'add',
        layerValue({ add: { a: refOf(compB) }, remove: {} }),
      );
      expect((await rowOf('lay', ref)).remove ?? null).toBeNull();
    });

    it('keeps what is removed, and an empty add', async () => {
      const ref = await insert(
        'remove',
        layerValue({ remove: { b: refOf(compB) } }),
      );
      const layer = await rowOf('lay', ref);
      expect(Object.keys(layer.add)).toEqual(['_hash']);
      expect(layer.remove.b).toBe(refOf(compB));
    });

    it('returns the base when nothing changes', async () => {
      for (const [command, value] of [
        ['add', { add: {} }],
        // Only the hash of the empty record
        ['remove', { remove: hip({}) }],
      ] as const) {
        expect(await insert(command, layerValue(value))).toBe(refOf(oldLayer));
      }
      expect(await rowCount('lay')).toBe(1);
    });

    it('writes a layer without changes on other slice ids', async () => {
      const ids = hip<SliceIds>({ base: refOf(oldIds), add: ['c'] });
      await db.core.import({ ids: { _type: 'sliceIds', _data: [ids] } } as any);
      const ref = await insert(
        'add',
        layerValue({ add: {}, sliceIdsTableRow: refOf(ids) }),
      );
      expect(ref).not.toBe(refOf(oldLayer));
      expect((await rowOf('lay', ref)).base).toBe(refOf(oldLayer));
    });

    it('writes a layer without changes when its base is not stored', async () => {
      const ref = await insert('add', layerValue({ base: 'MISSING', add: {} }));
      expect((await rowOf('lay', ref)).base).toBe('MISSING');
    });
  });

  describe('SliceIdController.insert()', () => {
    const insert = async (
      command: 'add' | 'remove',
      value: string[],
      base?: string,
    ) => {
      const controller = await db.getController('ids');
      const [row] = await controller.insert(
        command,
        value as any,
        undefined,
        base ? ({ base } as any) : undefined,
      );
      return row.idsRef as string;
    };

    it('leaves out an empty remove', async () => {
      const ids = await rowOf('ids', await insert('remove', []));
      expect(ids.add).toEqual([]);
      expect(ids.remove ?? null).toBeNull();
    });

    it('keeps what is removed', async () => {
      const ids = await rowOf(
        'ids',
        await insert('remove', ['b'], refOf(oldIds)),
      );
      expect(ids.remove).toEqual(['b']);
    });

    it('returns the base when nothing changes', async () => {
      for (const command of ['add', 'remove'] as const) {
        expect(await insert(command, [], refOf(oldIds))).toBe(refOf(oldIds));
      }
      expect(await rowCount('ids')).toBe(1);
    });
  });

  describe('Core.import()', () => {
    it('refuses an empty remove although rows are missing', async () => {
      const ids = hip<SliceIds>({ base: 'MISSING', add: ['c'], remove: [] });
      const layer = hip<Layer>(
        layerValue({
          base: 'MISSING',
          add: { a: 'MISSING' },
          remove: {},
        }) as unknown as Layer,
      );
      for (const data of [
        { ids: { _type: 'sliceIds', _data: [ids] } },
        { lay: { _type: 'layers', _data: [layer] } },
      ]) {
        await expect(db.core.import(data as any)).rejects.toThrow(
          'removeIsEmpty',
        );
      }
    });
  });

  describe('rows stored with an empty remove', () => {
    it('are read', async () => {
      expect((await rowOf('ids', refOf(oldIds))).remove).toEqual([]);
      const { rljson } = await db.get(Route.fromFlat('/lay/comps'), {});
      expect(rljson.lay._data).toHaveLength(1);
      expect(rljson.comps._data).toHaveLength(2);
    });

    it('serve as predecessor', async () => {
      const ids = hip<SliceIds>({ add: ['a', 'b', 'c'] });
      const layer = hip<Layer>({
        sliceIdsTable: 'ids',
        sliceIdsTableRow: refOf(ids),
        componentsTable: 'comps',
        add: { a: refOf(compA), b: refOf(compB), c: refOf(compA) },
      });
      await io.write({
        data: {
          ids: { _type: 'sliceIds', _data: [ids] },
          lay: { _type: 'layers', _data: [layer] },
        } as any,
      });

      const newIds = await deriveSliceIds(io, 'ids', refOf(oldIds), refOf(ids));
      expect(newIds.rows.ids._data[0]).toEqual(
        hip({ base: refOf(oldIds), add: ['c'] }),
      );

      const newLayer = await deriveLayer(
        io,
        'lay',
        refOf(oldLayer),
        refOf(layer),
      );
      const row = newLayer.rows.lay._data[0] as any;
      expect([row.base, row.add.c, 'remove' in row]).toEqual([
        refOf(oldLayer),
        refOf(compA),
        false,
      ]);
    });
  });
});
