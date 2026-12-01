// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { hip } from '@rljson/hash';
import { IoMem } from '@rljson/io';
import {
  createUsersTableCfg,
  maxShortUserId,
  Route,
  UserRow,
} from '@rljson/rljson';

import { beforeEach, describe, expect, it } from 'vitest';

import { Db } from '../../src/db';
import { UserIds } from '../../src/history/user-ids';

describe('UserIds', () => {
  let db: Db;

  beforeEach(async () => {
    const io = new IoMem();
    await io.init();
    await io.isReady();
    db = new Db(io);
  });

  const importRows = async (rows: UserRow[], table = 'users') =>
    db.core.import({
      [table]: { _type: 'components', _data: rows.map((r) => hip(r)) },
    } as any);

  describe('init', () => {
    it('creates the users table with its insert history', async () => {
      const ids = new UserIds(db);
      await ids.init();
      expect(ids.tableKey).toBe('users');
      expect(await db.core.hasTable('users')).toBe(true);
      expect(await db.core.hasTable('usersInsertHistory')).toBe(true);
      expect(ids.size).toBe(0);
    });

    it('keeps an existing table and loads it', async () => {
      const first = new UserIds(db, 'members');
      await first.init();
      await first.assign('long-a', 'A');

      const second = new UserIds(db, 'members');
      await second.init();
      expect(second.shortIdOf('long-a')).toBe(1);
    });
  });

  describe('assign', () => {
    let ids: UserIds;

    beforeEach(async () => {
      ids = new UserIds(db);
      await ids.init();
    });

    it('gives new users the next short ID', async () => {
      expect(await ids.assign('long-a', 'A')).toBe(1);
      expect(await ids.assign('long-b')).toBe(2);
      expect(ids.size).toBe(2);
      expect(ids.idOf(2)).toBe('long-b');
      expect(ids.displayNameOf(1)).toBe('A');
      expect(ids.displayNameOf(2)).toBeUndefined();
      expect(ids.shortIdOf('unknown')).toBeUndefined();
      expect(ids.idOf(99)).toBeUndefined();
    });

    it('keeps the short ID of a known user and writes nothing new', async () => {
      await ids.assign('long-a', 'A');
      const rowsBefore = (await db.core.dumpTable('users')).users._data.length;
      expect(await ids.assign('long-a', 'A')).toBe(1);
      expect((await db.core.dumpTable('users')).users._data).toHaveLength(
        rowsBefore,
      );
    });

    it('keeps the display name when none is given', async () => {
      await ids.assign('long-a', 'A');
      expect(await ids.assign('long-a')).toBe(1);
      expect(ids.displayNameOf(1)).toBe('A');
    });

    it('keeps the short ID when the display name changes', async () => {
      await ids.assign('long-a', 'A');
      await ids.assign('long-b', 'B');
      expect(await ids.assign('long-a', 'Anna')).toBe(1);
      expect(ids.displayNameOf(1)).toBe('Anna');

      // A fresh load takes the newest row of the user
      const reloaded = new UserIds(db);
      await reloaded.load();
      expect(reloaded.displayNameOf(1)).toBe('Anna');
      expect(reloaded.shortIdOf('long-b')).toBe(2);
    });

    it('never gives a short ID twice when called in parallel', async () => {
      const shortIds = await Promise.all([
        ids.assign('long-a'),
        ids.assign('long-b'),
        ids.assign('long-c'),
      ]);
      expect(shortIds.sort()).toEqual([1, 2, 3]);
    });

    it('continues after the highest short ID of the table', async () => {
      await importRows([{ id: 'imported', shortId: 40 }]);
      await ids.load();
      expect(await ids.assign('long-a')).toBe(41);
    });

    it('throws when all short IDs are given', async () => {
      await importRows([{ id: 'last', shortId: maxShortUserId }]);
      await ids.load();
      await expect(ids.assign('long-a')).rejects.toThrow(
        'UserIds: all 65535 short IDs are given, no short ID left for user "long-a".',
      );

      // A failed assign does not block the next one
      expect(await ids.assign('last')).toBe(maxShortUserId);
    });
  });

  describe('load', () => {
    it('reads rows without insert history', async () => {
      await db.core.createTable(createUsersTableCfg());
      await importRows([
        { id: 'a', shortId: 1 },
        { id: 'b', shortId: 2 },
      ]);
      const ids = new UserIds(db);
      await ids.load();
      expect(ids.size).toBe(2);
    });

    it('refuses an invalid short ID', async () => {
      await db.core.createTable(createUsersTableCfg());
      await importRows([{ id: 'a', shortId: 0 }]);
      await expect(new UserIds(db).load()).rejects.toThrow(
        'UserIds: user "a" has the invalid short ID 0.',
      );
    });

    it('refuses two users with one short ID', async () => {
      await db.core.createTable(createUsersTableCfg());
      await importRows([
        { id: 'a', shortId: 1 },
        { id: 'b', shortId: 1 },
      ]);
      await expect(new UserIds(db).load()).rejects.toThrow(
        /UserIds: users "[ab]" and "[ab]" share the short ID 1\./,
      );
    });

    it('refuses a user with two short IDs', async () => {
      await db.core.createTable(createUsersTableCfg());
      await importRows([
        { id: 'a', shortId: 1 },
        { id: 'a', shortId: 2 },
      ]);
      await expect(new UserIds(db).load()).rejects.toThrow(
        /UserIds: user "a" has the short IDs [12] and [12]\./,
      );
    });

    it('orders rows by their newest insert', async () => {
      const ids = new UserIds(db);
      await ids.init();
      await ids.assign('a', 'First');
      await ids.assign('a', 'Second');

      // Insert the first row again later: it becomes the newest
      const first = (await db.core.dumpTable('users')).users._data.find(
        (r: any) => r.displayName === 'First',
      )!;
      await new Promise((r) => setTimeout(r, 2));
      const { _hash, ...row } = first as any;
      void _hash;
      await db.insert(Route.fromFlat('/users'), {
        users: { _type: 'components', _data: [row] },
      });

      const reloaded = new UserIds(db);
      await reloaded.load();
      expect(reloaded.displayNameOf(1)).toBe('First');
    });

    it('counts a history row with an unreadable time ID as the oldest', async () => {
      const ids = new UserIds(db);
      await ids.init();
      await ids.assign('a', 'Kept');
      await importRows([{ id: 'a', shortId: 1, displayName: 'Old' }]);
      const old = hip<UserRow>({ id: 'a', shortId: 1, displayName: 'Old' });
      await db.core.import(
        {
          usersInsertHistory: {
            _type: 'insertHistory',
            _data: [{ timeId: 'no-time', usersRef: old._hash, route: '/users' }],
          },
        } as any,
        { validate: false },
      );
      const reloaded = new UserIds(db);
      await reloaded.load();
      expect(reloaded.displayNameOf(1)).toBe('Kept');
    });
  });
});
