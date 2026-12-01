// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { IoMem, SocketMock } from '@rljson/io';
import {
  ConnectorPayload,
  createTreesTableCfg,
  EditHistory,
  historyContextOf,
  InsertHistoryRow,
  Route,
  TableCfg,
  treeFromObject,
} from '@rljson/rljson';

import { beforeEach, describe, expect, it, vi } from 'vitest';

import { Connector } from '../../src/connector/connector';
import { Db } from '../../src/db';
import { EditChainManager } from '../../src/edit/edit-chain-manager';
import { staticExample } from '../../src/example-static/example-static';

// .............................................................................
const pricesCfg: TableCfg = {
  key: 'prices',
  type: 'components',
  columns: [
    { key: '_hash', type: 'string', titleLong: 'Hash', titleShort: 'Hash' },
    { key: 'id', type: 'string', titleLong: 'ID', titleShort: 'ID' },
    { key: 'price', type: 'number', titleLong: 'Price', titleShort: 'Price' },
  ],
  isHead: true,
  isRoot: true,
  isShared: false,
};

const pricesRoute = Route.fromFlat('/prices');

const priceTree = (id: string, price: number) => ({
  prices: { _type: 'components', _data: [{ id, price }] },
});

const historyOf = async (db: Db, table: string) =>
  (await db.core.dumpTable(table + 'InsertHistory'))[table + 'InsertHistory']
    ._data as InsertHistoryRow<any>[];

const newDb = async (options: ConstructorParameters<typeof Db>[1] = {}) => {
  const io = new IoMem();
  await io.init();
  await io.isReady();
  const db = new Db(io, options);
  await db.core.createTableWithInsertHistory(pricesCfg);
  return db;
};

// .............................................................................
describe('history context', () => {
  describe('Db.historyContext', () => {
    it('is the context of the Db without undefined values', async () => {
      const db = await newDb({ context: { user: 3, peer: undefined } });
      expect(db.historyContext()).toEqual({ user: 3 });
    });

    it('prefers the given context', async () => {
      const db = await newDb({ context: { user: 3 } });
      expect(db.historyContext({ user: 4 })).toEqual({ user: 4 });
    });

    it('refuses an invalid context before anything is written', async () => {
      const db = await newDb();
      await expect(
        db.insert(pricesRoute, priceTree('p1', 10), {
          context: { user: 'long-user-id' as any },
        }),
      ).rejects.toThrow(
        'Db: invalid history context. The user of a history context must ' +
          'be an integer from 1 to 65535, but is "long-user-id".',
      );
      expect((await db.core.dumpTable('prices')).prices._data).toEqual([]);
    });

    it('is undefined for an empty context', async () => {
      const db = await newDb();
      expect(db.historyContext()).toBeUndefined();
      expect(db.historyContext({ user: undefined })).toBeUndefined();
    });
  });

  describe('Db.insert', () => {
    it('writes the context of the Db into the insert history', async () => {
      const db = await newDb({ context: { user: 7 } });
      const [row] = await db.insert(pricesRoute, priceTree('p1', 10));
      expect(historyContextOf(row)).toEqual({ user: 7 });

      const [stored] = await historyOf(db, 'prices');
      expect(historyContextOf(stored)).toEqual({ user: 7 });
    });

    it('writes the context of the insert instead, if given', async () => {
      const db = await newDb({ context: { user: 7 } });
      const context = {
        type: 'service',
        service: 'nightly-import',
        user: 2,
      };
      const [row] = await db.insert(pricesRoute, priceTree('p1', 10), {
        context,
      });
      expect(historyContextOf(row)).toEqual(context);
      expect(historyContextOf((await historyOf(db, 'prices'))[0])).toEqual(context);
    });

    it('writes no context without one', async () => {
      const db = await newDb();
      const [row] = await db.insert(pricesRoute, priceTree('p1', 10));
      expect(historyContextOf(row)).toBeUndefined();
      expect(historyContextOf((await historyOf(db, 'prices'))[0])).toBeUndefined();
    });

    it('leaves the data and its hash untouched', async () => {
      const db = await newDb();
      const [a] = await db.insert(pricesRoute, priceTree('p1', 10), {
        context: { user: 1 },
      });
      const [b] = await db.insert(pricesRoute, priceTree('p1', 10), {
        context: { user: 2 },
      });

      // Same data, same ref
      expect(a.pricesRef).toBe(b.pricesRef);

      // One data row without a user
      const rows = (await db.core.dumpTable('prices')).prices._data;
      expect(rows).toHaveLength(1);
      expect(rows[0]).not.toHaveProperty('context');
      expect(rows[0]).not.toHaveProperty('user');

      // The user is stored flat, without a nested object
      const stored = await historyOf(db, 'prices');
      expect(stored.map((r) => r.user).sort()).toEqual([1, 2]);
      expect(stored.every((r) => r.context === undefined)).toBe(true);

      // Two history rows naming different users
      const users = (await historyOf(db, 'prices')).map((r) => historyContextOf(r));
      expect(users).toEqual(
        expect.arrayContaining([{ user: 1 }, { user: 2 }]),
      );
    });

    it('passes the context to the insert observers', async () => {
      const db = await newDb({ context: { user: 5 } });
      const observed: InsertHistoryRow<any>[] = [];
      db.registerObserver(pricesRoute, async (row) => {
        observed.push(row);
      });
      await db.insert(pricesRoute, priceTree('p1', 10));
      expect(observed.map((r) => historyContextOf(r))).toEqual([{ user: 5 }]);
    });

    it('passes the context to every level of a nested insert', async () => {
      const io = new IoMem();
      await io.init();
      await io.isReady();
      const db = new Db(io, { context: { user: 9 } });
      for (const tableCfg of staticExample().tableCfgs._data) {
        await db.core.createTableWithInsertHistory(tableCfg);
      }
      await db.core.import(staticExample());

      const observed: string[] = [];
      db.events.afterInsert((event) => {
        observed.push(`${event.route.flat}:${event.insertHistoryRow.user}`);
      });

      const carGeneral = staticExample().carGeneral._data[0];
      const { _hash, ...value } = carGeneral as any;
      void _hash;
      await db.insert(Route.fromFlat('/carCake/carGeneralLayer/carGeneral'), {
        carCake: {
          _type: 'cakes',
          _data: [
            {
              layers: {
                carGeneralLayer: {
                  _type: 'layers',
                  _data: [
                    {
                      add: {
                        VIN1: {
                          carGeneral: {
                            _type: 'components',
                            _data: [{ ...value, brand: 'Changed' }],
                          },
                        },
                      },
                    },
                  ],
                },
              },
            },
          ],
        },
      } as any);

      expect(observed.length).toBeGreaterThan(1);
      expect(observed.every((o) => o.endsWith(':9'))).toBe(true);
    });
  });

  describe('Db.insertTrees', () => {
    const treeKey = 'filesTree';
    const trees = () => treeFromObject({ a: 'x', b: { c: 'y' } });

    const treeDb = async (options: ConstructorParameters<typeof Db>[1]) => {
      const io = new IoMem();
      await io.init();
      await io.isReady();
      const db = new Db(io, options);
      await db.core.createTableWithInsertHistory(createTreesTableCfg(treeKey));
      return db;
    };

    it('writes the context of the Db or of the call', async () => {
      const db = await treeDb({ context: { user: 4 } });
      const [byDb] = await db.insertTrees(treeKey, trees());
      expect(historyContextOf(byDb)).toEqual({ user: 4 });

      const [byCall] = await db.insertTrees(treeKey, trees(), {
        context: { user: 6 },
      });
      expect(historyContextOf(byCall)).toEqual({ user: 6 });
      expect(byCall.filesTreeRef).toBe(byDb.filesTreeRef);

      const contexts = (await historyOf(db, treeKey)).map((r) => historyContextOf(r));
      expect(contexts).toEqual(
        expect.arrayContaining([{ user: 4 }, { user: 6 }]),
      );
    });

    it('writes no context without one', async () => {
      const db = await treeDb({});
      const [row] = await db.insertTrees(treeKey, trees());
      expect(historyContextOf(row)).toBeUndefined();
    });
  });

  describe('edit history', () => {
    const key = 'docTree';

    const chainDb = async (options: ConstructorParameters<typeof Db>[1]) => {
      const io = new IoMem();
      await io.init();
      await io.isReady();
      const db = new Db(io, options);
      await db.core.createTableWithInsertHistory(createTreesTableCfg(key));
      const chain = new EditChainManager(key, db);
      await chain.init();
      return { db, chain };
    };

    const editHistories = async (db: Db) =>
      (await db.core.dumpTable(key + 'EditHistory'))[key + 'EditHistory']
        ._data as EditHistory[];

    const action = { name: 'rename', type: 'rename', data: { to: 'b' } };

    it('gets the context of the Db', async () => {
      const { db, chain } = await chainDb({ context: { user: 3 } });
      await chain.append({ dataRef: 'ref-1', previous: [], action });
      expect(historyContextOf((await editHistories(db))[0])).toEqual({ user: 3 });
    });

    it('gets the context of the entry, if given', async () => {
      const { db, chain } = await chainDb({ context: { user: 3 } });
      await chain.append({
        dataRef: 'ref-1',
        previous: [],
        action,
        context: { user: 8 },
      });
      expect(historyContextOf((await editHistories(db))[0])).toEqual({ user: 8 });
    });

    it('gets no context without one', async () => {
      const { db, chain } = await chainDb({});
      await chain.append({ dataRef: 'ref-1', previous: [], action });
      expect(historyContextOf((await editHistories(db))[0])).toBeUndefined();
    });

    it('makes the entries of two users two entries', async () => {
      const { chain } = await chainDb({});
      const opts = { dataRef: 'ref-1', previous: [], action, timeId: 't:abcd' };
      const a = await chain.append({ ...opts, context: { user: 1 } });
      const b = await chain.append({ ...opts, context: { user: 2 } });
      const c = await chain.append({ ...opts, context: { user: 1 } });
      expect(a.head).not.toBe(b.head);
      expect(a.head).toBe(c.head);
    });
  });

  describe('Connector', () => {
    let db: Db;
    let socket: SocketMock;
    let connector: Connector;

    beforeEach(async () => {
      db = await newDb({ context: { user: 7 } });
      socket = new SocketMock();
      connector = new Connector(db, pricesRoute, socket);
    });

    const sent = () => {
      const payloads: ConnectorPayload[] = [];
      socket.on(pricesRoute.flat, (p: ConnectorPayload) => payloads.push(p));
      return payloads;
    };

    it('sends the context of an insert as ctx', async () => {
      const payloads = sent();
      await db.insert(pricesRoute, priceTree('p1', 10));
      await vi.waitFor(() => expect(payloads).toHaveLength(1));
      expect(payloads[0].ctx).toEqual({ user: 7 });
    });

    it('sends no ctx without a context', async () => {
      const payloads = sent();
      connector.send('ref-1');
      expect(payloads[0]).not.toHaveProperty('ctx');
    });

    it('hands a valid ctx to the listeners', async () => {
      const infos: any[] = [];
      connector.listen(async (_ref, _p, info) => {
        infos.push(info);
      });
      socket.emit(pricesRoute.flat, { o: 'other', r: 'ref-1', ctx: { user: 3 } });
      socket.emit(pricesRoute.flat, { o: 'other', r: 'ref-2', ctx: { user: 0 } });
      socket.emit(pricesRoute.flat, { o: 'other', r: 'ref-3' });
      expect(infos.map((i) => i.context)).toEqual([
        { user: 3 },
        undefined,
        undefined,
      ]);
    });
  });
});
