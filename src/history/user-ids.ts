// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import {
  createUsersTableCfg,
  getTimeIdTimestamp,
  InsertHistoryRow,
  isShortUserId,
  maxShortUserId,
  Route,
  ShortUserId,
  UserRow,
  usersTableKey,
} from '@rljson/rljson';

import { Db } from '../db.ts';

// .............................................................................
/**
 * Maps the long IDs of users to short ones and back, kept in a users table
 * (see `createUsersTableCfg` of `@rljson/rljson`).
 *
 * A short ID fits into one or two bytes and is what a history context
 * carries. {@link UserIds.assign} gives every new user the next free short
 * ID; a short ID is never given twice, as rows of the table are never removed.
 *
 * Only one writer should assign short IDs for a data set, so two writers
 * never give the same short ID to different users. {@link UserIds.load}
 * refuses a table where that happened.
 */
export class UserIds {
  /**
   * Constructor
   * @param db - The Db the users table lives in
   * @param tableKey - The key of the users table, `users` by default
   */
  constructor(
    private readonly _db: Db,
    readonly tableKey: string = usersTableKey,
  ) {}

  // ...........................................................................
  /**
   * Creates the users table with its insert history if it does not exist,
   * then loads it
   */
  async init(): Promise<void> {
    if (!(await this._db.core.hasTable(this.tableKey))) {
      await this._db.core.createTableWithInsertHistory(
        createUsersTableCfg(this.tableKey),
      );
    }
    await this.load();
  }

  // ...........................................................................
  /**
   * Reads the users table. Of several rows of one user, the newest one by
   * insert history wins.
   * @throws if two users share a short ID, a user has two short IDs, or a
   * short ID is out of range
   */
  async load(): Promise<void> {
    const rows = await this._rowsOldestFirst();

    const byId = new Map<string, UserRow>();
    const byShortId = new Map<ShortUserId, UserRow>();
    let maxShortId = 0;

    for (const row of rows) {
      if (!isShortUserId(row.shortId)) {
        throw new Error(
          `UserIds: user "${row.id}" has the invalid short ID ${row.shortId}.`,
        );
      }

      const sameShortId = byShortId.get(row.shortId);
      if (sameShortId && sameShortId.id !== row.id) {
        throw new Error(
          `UserIds: users "${sameShortId.id}" and "${row.id}" ` +
            `share the short ID ${row.shortId}.`,
        );
      }

      const sameId = byId.get(row.id);
      if (sameId && sameId.shortId !== row.shortId) {
        throw new Error(
          `UserIds: user "${row.id}" has the short IDs ` +
            `${sameId.shortId} and ${row.shortId}.`,
        );
      }

      byId.set(row.id, row);
      byShortId.set(row.shortId, row);
      maxShortId = Math.max(maxShortId, row.shortId);
    }

    this._byId = byId;
    this._byShortId = byShortId;
    this._maxShortId = maxShortId;
  }

  // ...........................................................................
  /**
   * Returns the short ID of a user, giving the next free one to a new user.
   * A known user keeps the short ID; a new display name is written as a new
   * row, no display name keeps the known one.
   * @param id - The long ID of the user
   * @param displayName - A name to show for the user
   * @returns The short ID
   * @throws if all short IDs are given
   */
  async assign(id: string, displayName?: string): Promise<ShortUserId> {
    // Assign one after the other, so two calls never take the same short ID
    const result = this._queue.then(() => this._assign(id, displayName));
    this._queue = result.catch(() => undefined);
    return result;
  }

  // ...........................................................................
  /**
   * The short ID of a user
   * @param id - The long ID of the user
   */
  shortIdOf(id: string): ShortUserId | undefined {
    return this._byId.get(id)?.shortId;
  }

  /**
   * The long ID of a user
   * @param shortId - The short ID of the user
   */
  idOf(shortId: ShortUserId): string | undefined {
    return this._byShortId.get(shortId)?.id;
  }

  /**
   * The display name of a user
   * @param shortId - The short ID of the user
   */
  displayNameOf(shortId: ShortUserId): string | undefined {
    return this._byShortId.get(shortId)?.displayName;
  }

  /** The number of known users */
  get size(): number {
    return this._byId.size;
  }

  // ######################
  // Private
  // ######################

  private _byId = new Map<string, UserRow>();
  private _byShortId = new Map<ShortUserId, UserRow>();
  private _maxShortId = 0;
  private _queue: Promise<unknown> = Promise.resolve();

  private async _assign(
    id: string,
    displayName?: string,
  ): Promise<ShortUserId> {
    // A known user keeps the row unless a new display name is given
    const known = this._byId.get(id);
    if (
      known &&
      (displayName === undefined || known.displayName === displayName)
    ) {
      return known.shortId;
    }

    const shortId = known?.shortId ?? this._maxShortId + 1;
    if (shortId > maxShortUserId) {
      throw new Error(
        `UserIds: all ${maxShortUserId} short IDs are given, ` +
          `no short ID left for user "${id}".`,
      );
    }

    const row: UserRow = { id, shortId };
    if (displayName !== undefined) row.displayName = displayName;

    await this._db.insert(Route.fromFlat(this.tableKey), {
      [this.tableKey]: { _type: 'components', _data: [row] },
    });

    this._byId.set(id, row);
    this._byShortId.set(shortId, row);
    this._maxShortId = Math.max(this._maxShortId, shortId);
    return shortId;
  }

  // ...........................................................................
  /** The rows of the users table, the oldest first by insert history */
  private async _rowsOldestFirst(): Promise<UserRow[]> {
    const dump = await this._db.core.dumpTable(this.tableKey);
    const rows = dump[this.tableKey]._data as UserRow[];

    const historyKey = this.tableKey + 'InsertHistory';
    const insertedAt = new Map<string, number>();
    if (await this._db.core.hasTable(historyKey)) {
      const history = (await this._db.core.dumpTable(historyKey))[historyKey]
        ._data as InsertHistoryRow<any>[];
      for (const entry of history) {
        const ref = (entry as any)[this.tableKey + 'Ref'] as string;
        const time = getTimeIdTimestamp(entry.timeId) ?? 0;
        insertedAt.set(ref, Math.max(insertedAt.get(ref) ?? 0, time));
      }
    }

    // Rows without history (e.g. imported) count as the oldest
    return [...rows].sort(
      (a, b) =>
        (insertedAt.get(a._hash!) ?? 0) - (insertedAt.get(b._hash!) ?? 0),
    );
  }
}
