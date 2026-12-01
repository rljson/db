// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { IoMem } from '@rljson/io';
import { Route, TableCfg } from '@rljson/rljson';

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { Db } from '../../src/db';
import { HistoryIndex } from '../../src/history/history-index';

// .............................................................................
const cfg = (key: string): TableCfg => ({
  key,
  type: 'components',
  columns: [
    { key: '_hash', type: 'string', titleLong: 'Hash', titleShort: 'Hash' },
    { key: 'id', type: 'string', titleLong: 'ID', titleShort: 'ID' },
    { key: 'price', type: 'number', titleLong: 'Price', titleShort: 'Price' },
    { key: 'name', type: 'string', titleLong: 'Name', titleShort: 'Name' },
  ],
  isHead: true,
  isRoot: true,
  isShared: false,
});

describe('HistoryIndex', () => {
  let db: Db;
  let index: HistoryIndex;
  let now = 1_700_000_000_000;

  const write = async (
    table: string,
    row: { id?: string; price?: number; name?: string },
    user?: number,
  ) => {
    now += 1000;
    vi.setSystemTime(now);
    const [result] = await db.insert(
      Route.fromFlat('/' + table),
      { [table]: { _type: 'components', _data: [row] } },
      { context: user === undefined ? undefined : { user } },
    );
    return (result as any)[table + 'Ref'] as string;
  };

  beforeEach(async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    const io = new IoMem();
    await io.init();
    await io.isReady();
    db = new Db(io);
    await db.core.createTableWithInsertHistory(cfg('prices'));
    await db.core.createTableWithInsertHistory(cfg('notes'));
  });

  afterEach(() => {
    index?.dispose();
    vi.useRealTimers();
  });

  describe('built from the history', () => {
    beforeEach(async () => {
      await write('prices', { id: 'p1', price: 10, name: 'Chair' }, 1);
      await write('prices', { id: 'p1', price: 12, name: 'Chair' }, 2);
      await write('prices', { id: 'p1', price: 12, name: 'Armchair' }, 3);
      await write('prices', { id: 'p1', price: 10, name: 'Armchair' }, 2);
      await write('prices', { id: 'p2', price: 5 }, 3);
      index = new HistoryIndex(db);
      await index.add('prices');
    });

    it('answers who wrote a row and when', async () => {
      const ref = await write('notes', { id: 'n1', name: 'x' }, 9);
      expect(index.whoWrote('notes', ref)).toBeUndefined();

      const priceRef = (await db.core.dumpTable('prices')).prices._data.find(
        (r: any) => r.price === 5,
      )!._hash as string;
      const entry = index.whoWrote('prices', priceRef)!;
      expect(entry).toMatchObject({
        table: 'prices',
        ref: priceRef,
        user: 3,
        context: { user: 3 },
        objectId: 'p2',
        route: '/prices',
      });
      expect(entry.time).toBe(1_700_000_005_000);
    });

    it('lists the changes of an object, the oldest first', () => {
      const changes = index.changesOf('prices', 'p1');
      expect(changes.map((c) => c.user)).toEqual([1, 2, 3, 2]);
      expect(index.changesOf('prices', 'unknown')).toEqual([]);
      expect(index.size).toBe(5);
    });

    it('answers creator and participants', () => {
      expect(index.creatorOf('prices', 'p1')).toBe(1);
      expect(index.participantsOf('prices', 'p1')).toEqual([1, 2, 3]);
      expect(index.creatorOf('prices', 'unknown')).toBeUndefined();
      expect(index.participantsOf('prices', 'unknown')).toEqual([]);
    });

    it('lists the changes of a user', () => {
      expect(index.changesBy(2).map((c) => c.objectId)).toEqual(['p1', 'p1']);
      expect(index.changesBy(99)).toEqual([]);
    });

    it('answers who changed a value when', async () => {
      const prices = await index.valueChanges('prices', 'p1', 'price');
      expect(prices.map((c) => [c.user, c.value])).toEqual([
        [1, 10],
        [2, 12],
        [2, 10],
      ]);

      const names = await index.valueChanges('prices', 'p1', 'name');
      expect(names.map((c) => [c.user, c.value])).toEqual([
        [1, 'Chair'],
        [3, 'Armchair'],
      ]);

      expect(await index.valueChanges('prices', 'p2', 'name')).toEqual([
        expect.objectContaining({ user: 3, value: undefined }),
      ]);
      expect(await index.valueChanges('prices', 'none', 'name')).toEqual([]);
    });

    it('follows later inserts of added tables', async () => {
      await write('prices', { id: 'p1', price: 20, name: 'Armchair' }, 4);
      await index.flush();
      expect(index.participantsOf('prices', 'p1')).toEqual([1, 2, 3, 4]);
    });

    it('ignores inserts of other tables and adds a table only once', async () => {
      await write('notes', { id: 'n1', name: 'x' }, 9);
      await index.flush();
      expect(index.changesBy(9)).toEqual([]);

      await index.add('prices');
      expect(index.size).toBe(5);
    });

    it('stops following after dispose', async () => {
      index.dispose();
      await write('prices', { id: 'p1', price: 30 }, 5);
      await index.flush();
      expect(index.changesBy(5)).toEqual([]);
    });
  });

  describe('rows and contexts', () => {
    it('indexes changes without user or object', async () => {
      const ref = await write('prices', { price: 7 });
      index = new HistoryIndex(db);
      await index.add('prices');
      const entry = index.whoWrote('prices', ref)!;
      expect(entry.user).toBeUndefined();
      expect(entry.context).toBeUndefined();
      expect(entry.objectId).toBeUndefined();
    });

    it('takes another object id', async () => {
      await write('prices', { name: 'Chair', price: 1 }, 1);
      await write('prices', { name: 'Chair', price: 2 }, 2);
      await write('prices', { name: 'Chair', price: 3 });
      index = new HistoryIndex(db, {
        objectIdOf: (row) => row['name'] as string,
      });
      await index.add('prices');
      expect(index.participantsOf('prices', 'Chair')).toEqual([1, 2]);
    });

    it('keeps the rest of the context and ignores an invalid user', async () => {
      await db.insert(
        Route.fromFlat('/prices'),
        { prices: { _type: 'components', _data: [{ id: 'p1', price: 1 }] } },
        { context: { type: 'service', service: 'import', user: 2 } },
      );
      await db.core.import(
        {
          pricesInsertHistory: {
            _type: 'insertHistory',
            _data: [
              {
                timeId: 'no-time',
                pricesRef: 'missing-row',
                route: '/prices',
                user: 0,
              },
            ],
          },
        } as any,
        { validate: false },
      );
      index = new HistoryIndex(db);
      await index.add('prices');

      const [entry] = index.changesOf('prices', 'p1');
      expect(entry.context).toEqual({
        type: 'service',
        service: 'import',
        user: 2,
      });

      const broken = index.whoWrote('prices', 'missing-row')!;
      expect(broken.user).toBeUndefined();
      expect(broken.time).toBe(0);
      expect(broken.objectId).toBeUndefined();
    });

    it('orders entries of one time by time ID across tables', async () => {
      index = new HistoryIndex(db);
      await index.add('prices');
      await index.add('notes');
      const row = (table: string, timeId: string) => ({
        [table + 'InsertHistory']: {
          _type: 'insertHistory',
          _data: [{ timeId, [table + 'Ref']: 'r-' + timeId, route: '/' + table, user: 1 }],
        },
      });

      // Same time, time IDs in any order, and the same time ID in two tables
      db.events.emitInsert(Route.fromFlat('/prices'), row('prices', '5:bbbb').pricesInsertHistory._data[0] as any);
      db.events.emitInsert(Route.fromFlat('/prices'), row('prices', '5:aaaa').pricesInsertHistory._data[0] as any);
      db.events.emitInsert(Route.fromFlat('/notes'), row('notes', '5:aaaa').notesInsertHistory._data[0] as any);
      db.events.emitInsert(Route.fromFlat('/notes'), row('notes', '5:cccc').notesInsertHistory._data[0] as any);
      await index.flush();

      expect(index.changesBy(1).map((e) => `${e.table}:${e.timeId}`)).toEqual([
        'prices:5:aaaa',
        'notes:5:aaaa',
        'prices:5:bbbb',
        'notes:5:cccc',
      ]);
    });

    it('ignores insert events without a ref column', async () => {
      index = new HistoryIndex(db);
      await index.add('prices');
      db.events.emitInsert(Route.fromFlat('/prices'), {
        timeId: '1:abcd',
        route: '/prices',
      } as any);
      await index.flush();
      expect(index.size).toBe(0);
    });

    it('goes on after an insert that fails to be indexed', async () => {
      const errors = vi.fn();
      const io = new IoMem();
      await io.init();
      await io.isReady();
      const { DbEvents } = await import('../../src/events/db-events');
      db = new Db(io, { events: new DbEvents({ onObserverError: errors }) });
      await db.core.createTableWithInsertHistory(cfg('prices'));
      index = new HistoryIndex(db);
      await index.add('prices');

      const read = vi
        .spyOn(db.core, 'readRowsByHashes')
        .mockRejectedValueOnce(new Error('read failed'));
      await write('prices', { id: 'p1', price: 1 }, 1);
      await index.flush();
      await vi.waitFor(() => expect(errors).toHaveBeenCalled());
      read.mockRestore();

      await write('prices', { id: 'p1', price: 2 }, 2);
      await index.flush();
      expect(index.participantsOf('prices', 'p1')).toEqual([2]);
    });
  });
});
