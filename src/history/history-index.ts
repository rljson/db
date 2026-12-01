// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { Json, JsonValue } from '@rljson/json';
import {
  getTimeIdTimestamp,
  HistoryContext,
  historyContextOf,
  InsertHistoryRow,
  isShortUserId,
  ShortUserId,
} from '@rljson/rljson';

import { Db } from '../db.ts';

// .............................................................................
/** One change as the insert history recorded it */
export interface HistoryEntry {
  /** The table the change was written to */
  readonly table: string;

  /** The ref of the row the change wrote */
  readonly ref: string;

  /** The time ID of the insert history row */
  readonly timeId: string;

  /** When the change was made, in ms since epoch, from the time ID */
  readonly time: number;

  /** The route of the insert */
  readonly route: string;

  /** Who or what caused the change, if recorded */
  readonly context?: HistoryContext;

  /** The short ID of the user in the context, if any */
  readonly user?: ShortUserId;

  /** The object the row belongs to, see {@link HistoryIndexOptions} */
  readonly objectId?: string;
}

/** A change of one column of an object, see {@link HistoryIndex.valueChanges} */
export interface ValueChange extends HistoryEntry {
  /** The value of the column after the change */
  readonly value: JsonValue | null | undefined;
}

/** Options of {@link HistoryIndex} */
export interface HistoryIndexOptions {
  /**
   * Returns the object a row belongs to. All versions of an object share it.
   * Default: the `id` column of the row, if it is a string.
   */
  readonly objectIdOf?: (row: Json, table: string) => string | undefined;
}

// .............................................................................
/**
 * Answers "who changed this when" from the insert histories of a Db.
 *
 * The index is built from the insert history tables added with
 * {@link HistoryIndex.add} and follows every later insert of the Db through
 * its event model. It keeps the entries in memory, by ref, by object and by
 * user, so a question costs a map lookup instead of a scan of the history.
 */
export class HistoryIndex {
  /**
   * Constructor
   * @param db - The Db whose insert histories are indexed
   * @param options - How rows are mapped to objects
   */
  constructor(
    private readonly _db: Db,
    options: HistoryIndexOptions = {},
  ) {
    this._objectIdOf = options.objectIdOf ?? defaultObjectIdOf;
    this._removeObserver = this._db.events.afterInsert(
      (event) => this._onInsert(event.insertHistoryRow),
      { name: 'HistoryIndex' },
    );
  }

  // ...........................................................................
  /**
   * Indexes the insert history of a table and follows its later inserts
   * @param table - The table whose insert history is indexed
   */
  async add(table: string): Promise<void> {
    if (this._tables.has(table)) return;
    this._tables.add(table);

    const historyKey = table + 'InsertHistory';
    const dump = await this._db.core.dumpTable(historyKey);
    const rows = dump[historyKey]._data as InsertHistoryRow<any>[];
    await this._addRows(table, rows);
  }

  // ...........................................................................
  /** Waits until the inserts seen so far are indexed */
  async flush(): Promise<void> {
    await this._pending;
  }

  /** Stops following the inserts of the Db */
  dispose(): void {
    this._removeObserver();
  }

  // ...........................................................................
  /**
   * Who wrote a row, and when: the first change that wrote the ref
   * @param table - The table of the row
   * @param ref - The ref of the row
   */
  whoWrote(table: string, ref: string): HistoryEntry | undefined {
    return this._byRef.get(table + '|' + ref)?.[0];
  }

  /**
   * The changes of an object, the oldest first
   * @param table - The table of the object
   * @param objectId - The object
   */
  changesOf(table: string, objectId: string): readonly HistoryEntry[] {
    return this._byObject.get(table + '|' + objectId) ?? [];
  }

  /**
   * The user who created an object: the user of its first change
   * @param table - The table of the object
   * @param objectId - The object
   */
  creatorOf(table: string, objectId: string): ShortUserId | undefined {
    return this.changesOf(table, objectId)[0]?.user;
  }

  /**
   * The users who changed an object, the creator included, in the order of
   * their first change
   * @param table - The table of the object
   * @param objectId - The object
   */
  participantsOf(table: string, objectId: string): ShortUserId[] {
    const users = new Set<ShortUserId>();
    for (const entry of this.changesOf(table, objectId)) {
      if (entry.user !== undefined) users.add(entry.user);
    }
    return [...users];
  }

  /**
   * The changes a user made, the oldest first
   * @param user - The short ID of the user
   */
  changesBy(user: ShortUserId): readonly HistoryEntry[] {
    return this._byUser.get(user) ?? [];
  }

  // ...........................................................................
  /**
   * The changes of one column of an object: each change whose value of the
   * column differs from the change before, the oldest first. Answers "who
   * changed this value when".
   * @param table - The table of the object
   * @param objectId - The object
   * @param column - The column
   */
  async valueChanges(
    table: string,
    objectId: string,
    column: string,
  ): Promise<ValueChange[]> {
    const entries = this.changesOf(table, objectId);
    const rows = await this._db.core.readRowsByHashes(
      table,
      entries.map((e) => e.ref),
    );

    const result: ValueChange[] = [];
    let previous: string | undefined;
    for (const entry of entries) {
      const value = rows.get(entry.ref)?.[column];
      const key = JSON.stringify(value ?? null);
      if (result.length > 0 && key === previous) continue;
      previous = key;
      result.push({ ...entry, value });
    }
    return result;
  }

  /** The number of indexed changes */
  get size(): number {
    return this._timeIds.size;
  }

  // ######################
  // Private
  // ######################

  private readonly _objectIdOf: (row: Json, table: string) => string | undefined;
  private readonly _removeObserver: () => void;
  private readonly _tables = new Set<string>();
  private readonly _timeIds = new Set<string>();
  private readonly _byRef = new Map<string, HistoryEntry[]>();
  private readonly _byObject = new Map<string, HistoryEntry[]>();
  private readonly _byUser = new Map<ShortUserId, HistoryEntry[]>();
  private _pending: Promise<unknown> = Promise.resolve();

  // ...........................................................................
  private _onInsert(row: InsertHistoryRow<any>): Promise<void> | void {
    const table = tableOf(row);
    if (!table || !this._tables.has(table)) return;
    const done = this._pending.then(() => this._addRows(table, [row]));
    // A failed insert must not block the ones after it; the event model
    // reports the error of the returned promise
    this._pending = done.catch(() => undefined);
    return done;
  }

  // ...........................................................................
  private async _addRows(
    table: string,
    rows: InsertHistoryRow<any>[],
  ): Promise<void> {
    const refKey = table + 'Ref';
    const fresh = rows.filter((r) => !this._timeIds.has(table + '|' + r.timeId));
    if (fresh.length === 0) return;

    const dataRows = await this._db.core.readRowsByHashes(
      table,
      fresh.map((r) => (r as any)[refKey] as string),
    );

    for (const row of fresh) {
      const ref = (row as any)[refKey] as string;
      const dataRow = dataRows.get(ref);
      const user = row.user;
      const entry: HistoryEntry = {
        table,
        ref,
        timeId: row.timeId,
        time: getTimeIdTimestamp(row.timeId) ?? 0,
        route: row.route,
        context: historyContextOf(row),
        user: isShortUserId(user) ? user : undefined,
        objectId: dataRow ? this._objectIdOf(dataRow, table) : undefined,
      };
      this._timeIds.add(table + '|' + row.timeId);
      insertSorted(this._byRef, table + '|' + ref, entry);
      if (entry.objectId !== undefined) {
        insertSorted(this._byObject, table + '|' + entry.objectId, entry);
      }
      if (entry.user !== undefined) {
        insertSorted(this._byUser, entry.user, entry);
      }
    }
  }
}

// .............................................................................
const defaultObjectIdOf = (row: Json): string | undefined =>
  typeof row['id'] === 'string' ? row['id'] : undefined;

// .............................................................................
/** The table of an insert history row: the key of its `<table>Ref` column */
const tableOf = (row: InsertHistoryRow<any>): string | undefined => {
  for (const key of Object.keys(row)) {
    if (key.endsWith('Ref')) return key.slice(0, -'Ref'.length);
  }
  return undefined;
};

// .............................................................................
/** Adds an entry to a list of a map, keeping the list sorted by time */
const insertSorted = <K>(
  map: Map<K, HistoryEntry[]>,
  key: K,
  entry: HistoryEntry,
): void => {
  let list = map.get(key);
  if (!list) {
    list = [];
    map.set(key, list);
  }
  let i = list.length;
  while (i > 0 && compare(list[i - 1], entry) > 0) i--;
  list.splice(i, 0, entry);
};

const compare = (a: HistoryEntry, b: HistoryEntry): number =>
  a.time - b.time || (a.timeId < b.timeId ? -1 : a.timeId > b.timeId ? 1 : 0);
