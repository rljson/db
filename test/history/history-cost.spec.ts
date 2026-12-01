// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { IoMem } from '@rljson/io';
import { HistoryContext, Route, TableCfg } from '@rljson/rljson';

import { describe, expect, it } from 'vitest';

import { Db } from '../../src/db';
import { HistoryIndex } from '../../src/history/history-index';

// Measures what the history context costs. The figures are printed; the
// budgets are loose, so a slow machine does not fail the test.

const cfg: TableCfg = {
  key: 'items',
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

const route = Route.fromFlat('/items');
const writes = 1000;
const objects = 50;
const users = 100;

const newDb = async () => {
  const io = new IoMem();
  await io.init();
  await io.isReady();
  const db = new Db(io);
  await db.core.createTableWithInsertHistory(cfg);
  return db;
};

const writeAll = async (
  db: Db,
  contextOf: (i: number) => HistoryContext | undefined,
) => {
  const start = performance.now();
  for (let i = 0; i < writes; i++) {
    await db.insert(
      route,
      {
        items: {
          _type: 'components',
          _data: [{ id: 'item-' + (i % objects), price: i }],
        },
      },
      { context: contextOf(i) },
    );
  }
  return (performance.now() - start) / writes;
};

const historyBytes = async (db: Db) => {
  const rows = (await db.core.dumpTable('itemsInsertHistory'))
    .itemsInsertHistory._data;
  return JSON.stringify(rows).length / rows.length;
};

const usPerCall = (fn: () => unknown, calls = 10_000) => {
  const start = performance.now();
  for (let i = 0; i < calls; i++) fn();
  return ((performance.now() - start) * 1000) / calls;
};

const log = (what: string, value: number, unit: string) =>
  console.log(`history cost: ${what}: ${value.toFixed(2)} ${unit}`);

describe('history context cost', () => {
  it('costs little per write and per question', async () => {
    // Warm up, so the first measurement is not the slowest
    await writeAll(await newDb(), () => undefined);

    // Writes
    const plain = await newDb();
    const plainMs = await writeAll(plain, () => undefined);
    const plainBytes = await historyBytes(plain);

    const byUser = await newDb();
    const userMs = await writeAll(byUser, (i) => ({ user: 1 + (i % users) }));
    const userBytes = await historyBytes(byUser);

    const byService = await newDb();
    await writeAll(byService, (i) => ({
      type: 'service',
      service: 'import',
      user: 1 + (i % users),
    }));
    const serviceBytes = await historyBytes(byService);

    log('write without context', plainMs, 'ms/insert');
    log('write with user', userMs, 'ms/insert');
    log('history row without context', plainBytes, 'bytes');
    log('history row with user', userBytes, 'bytes');
    log('history row with service context', serviceBytes, 'bytes');

    // A user costs a few bytes, not a nested hashed object
    expect(userBytes - plainBytes).toBeLessThan(15);
    expect(userMs).toBeLessThan(plainMs * 1.5 + 1);

    // Questions
    const start = performance.now();
    const index = new HistoryIndex(byUser);
    await index.add('items');
    const buildMs = performance.now() - start;
    log(`index build (${writes} changes)`, buildMs, 'ms');

    const followStart = performance.now();
    await writeAll(byUser, (i) => ({ user: 1 + (i % users) }));
    await index.flush();
    const followMs = (performance.now() - followStart) / writes;
    log('write with user, index following', followMs, 'ms/insert');
    expect(index.size).toBe(2 * writes);

    const anyRef = index.changesOf('items', 'item-7')[3].ref;
    const whoUs = usPerCall(() => index.whoWrote('items', anyRef));
    const creatorUs = usPerCall(() => index.creatorOf('items', 'item-7'));
    const participantsUs = usPerCall(() =>
      index.participantsOf('items', 'item-7'),
    );
    log('whoWrote', whoUs, 'µs/call');
    log('creatorOf', creatorUs, 'µs/call');
    log(`participantsOf (${(2 * writes) / objects} changes)`, participantsUs, 'µs/call');

    const valueStart = performance.now();
    const changes = await index.valueChanges('items', 'item-7', 'price');
    const valueMs = performance.now() - valueStart;
    log('valueChanges', valueMs, 'ms/call');

    // Without the index, the question scans the whole history
    const scanStart = performance.now();
    const history = (await byUser.core.dumpTable('itemsInsertHistory'))
      .itemsInsertHistory._data as any[];
    const rows = (await byUser.core.dumpTable('items')).items._data as any[];
    const idOf = new Map(rows.map((r) => [r._hash, r.id]));
    const scanned = history.filter((h) => idOf.get(h.itemsRef) === 'item-7');
    const scanMs = performance.now() - scanStart;
    log('participants by scanning the history', scanMs, 'ms/call');

    expect(scanned.length).toBe((2 * writes) / objects);
    expect(changes.length).toBeGreaterThan(1);
    expect(whoUs).toBeLessThan(50);
    expect(participantsUs).toBeLessThan(200);
    index.dispose();
  }, 60_000);
});
