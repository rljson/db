// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { Io, IoMem } from '@rljson/io';
import { Json, JsonValue } from '@rljson/json';
import {
  BaseValidator,
  ContentType,
  createInsertHistoryTableCfg,
  Rljson,
  TableCfg,
  Validate,
  Tables,
} from '@rljson/rljson';

/** Options of {@link Core} */
export interface CoreOptions {
  /**
   * Asked before every row read: true reads past the row caches and keeps
   * the result out of them, e.g. while the Io decides anew on every read.
   * Default: never.
   */
  readonly bypassRowCache?: () => boolean;
}

/** Implements core functionalities like importing data, setting tables  */
export class Core {
  // ...........................................................................
  constructor(
    private readonly _io: Io,
    options: CoreOptions = {},
  ) {
    this._bypassRowCache = options.bypassRowCache ?? (() => false);
  }

  /** See {@link CoreOptions.bypassRowCache} */
  private readonly _bypassRowCache: () => boolean;

  static example = async () => {
    return new Core(await IoMem.example());
  };

  /**
   * Cache of raw table configurations.
   * Invalidated whenever a table is created or extended.
   */
  private _tableCfgsCache: TableCfg[] | null = null;

  /**
   * Positive-only cache of existing tables. Tables can never be dropped
   * through the Io interface, so a `true` result stays valid forever.
   */
  private readonly _existingTables = new Set<string>();

  /**
   * Content types by table. The content type of a table is fixed at
   * creation time and never changes.
   */
  private readonly _contentTypes = new Map<string, ContentType>();

  /**
   * Incremented whenever a table is created or extended. Consumers can
   * use this to invalidate configuration-derived caches.
   */
  private _cfgVersion = 0;

  /** The current configuration version */
  get cfgVersion(): number {
    return this._cfgVersion;
  }

  // ...........................................................................
  /**
   * Creates a table and an insertHistory for the table
   * @param tableCfg TableCfg of table to create
   */
  async createTableWithInsertHistory(tableCfg: TableCfg): Promise<void> {
    await this.createTable(tableCfg);
    await this.createInsertHistory(tableCfg);
  }

  /**
   * Creates the tables described by the table configurations of an Rljson
   * object, each with an insert history, so that the data can be imported
   * afterwards.
   *
   * - Tables are created in the order of `data.tableCfgs._data`.
   * - The table `tableCfgs` is skipped: every Io has it.
   * - Insert history tables found in the data are created as they are,
   *   without an insert history of their own.
   * - Existing tables are extended, like `createTable` does.
   * @param data Rljson with a `tableCfgs` table
   * @throws when `data` has no `tableCfgs` table
   */
  async createTablesFromData(data: Rljson): Promise<void> {
    const tableCfgs = data.tableCfgs?._data as TableCfg[] | undefined;
    if (!tableCfgs) {
      throw new Error(
        'Core.createTablesFromData: data has no tableCfgs table.',
      );
    }

    for (const tableCfg of tableCfgs) {
      if (tableCfg.key === 'tableCfgs') continue;
      if (tableCfg.key.endsWith('InsertHistory')) {
        await this.createTable(tableCfg);
      } else {
        await this.createTableWithInsertHistory(tableCfg);
      }
    }
  }

  /**
   * Creates a table
   * @param tableCfg TableCfg of table to create
   */
  async createTable(tableCfg: TableCfg): Promise<void> {
    this._tableCfgsCache = null;
    this._cfgVersion++;
    return this._io.createOrExtendTable({ tableCfg });
  }
  /**
   * Creates an insertHistory table for a given table
   * @param tableCfg TableCfg of table
   */
  async createInsertHistory(tableCfg: TableCfg): Promise<void> {
    const cfg = createInsertHistoryTableCfg(tableCfg);
    await this.createTable(cfg);
  }

  // ...........................................................................
  /**
   * Returns a dump of the database
   */
  dump(): Promise<Rljson> {
    return this._io.dump();
  }

  /**
   * Returns a dump of a table.
   * @returns a dump of a table.
   * @throws when table name does not exist
   */
  async dumpTable(table: string): Promise<Rljson> {
    return await this._io.dumpTable({ table });
  }

  // ...........................................................................
  /**
   * Imports data into the memory.
   * @param data - The rljson data to import.
   * @param options - Set `validate: false` to skip validation for
   *   internally constructed payloads whose shape is fixed by the caller.
   *   Set `createTables: true` to create the tables of `data.tableCfgs`
   *   before writing, see `createTablesFromData`.
   * @throws {Error} If the data is invalid.
   */
  async import(
    data: Rljson,
    options?: { validate?: boolean; createTables?: boolean },
  ): Promise<void> {
    if (options?.validate !== false) {
      // Throw an error if the data is invalid
      const validate = new Validate();
      validate.addValidator(new BaseValidator());

      const result = await validate.run(data);
      // If there are errors and they are not refsNotFound, throw an error
      // refsNotFound can be ignored because we dont check against existing data
      // when importing new data
      if (
        (result.hasErrors || (result.base && result.base.hasErrors)) &&
        !result.base.refsNotFound &&
        !result.base.layerBasesNotFound
      ) {
        throw new Error(
          'The imported rljson data is not valid:\n' +
            JSON.stringify(result, null, 2),
        );
      }
    }

    // Create the tables described by the data
    if (options?.createTables) {
      await this.createTablesFromData(data);
    }

    // Write data
    await this._io.write({ data });
  }

  // ...........................................................................
  /**
   * Returns the tables of the database
   * @returns a Tables view on the dump of the database
   */
  async tables(): Promise<Tables> {
    return new Tables(await this._io.dump());
  }

  // ...........................................................................
  async hasTable(table: string): Promise<boolean> {
    if (this._existingTables.has(table)) {
      return true;
    }
    const exists = await this._io.tableExists(table);
    if (exists) {
      this._existingTables.add(table);
    }
    return exists;
  }

  // ...........................................................................
  async contentType(table: string): Promise<ContentType> {
    const cached = this._contentTypes.get(table);
    if (cached) {
      return cached;
    }
    const contentType = await this._io.contentType({ table });
    this._contentTypes.set(table, contentType);
    return contentType;
  }

  // ...........................................................................
  async tableCfg(table: string): Promise<TableCfg> {
    this._tableCfgsCache ??= await this._io.rawTableCfgs();
    let tableCfg = this._tableCfgsCache.find((tc) => tc.key === table);

    // The table may have been created by another Db instance sharing the
    // Io, or appeared on a remote io (IoMulti) after the first fetch —
    // refetch once before giving up.
    if (!tableCfg) {
      this._tableCfgsCache = await this._io.rawTableCfgs();
      tableCfg = this._tableCfgsCache.find((tc) => tc.key === table);
    }

    return tableCfg as TableCfg;
  }

  // ...........................................................................
  /**
   * Content-addressed row cache. Rows are identified by their content
   * hash and are immutable, so a cached (table, hash) result can never
   * become stale. Only successful single-row reads are cached — a miss
   * may become a hit after a later insert.
   */
  private readonly _rowCache = new Map<string, Rljson>();

  /** In-flight single-row reads, used to coalesce concurrent requests */
  private readonly _rowReadsInFlight = new Map<string, Promise<Rljson>>();

  /** Maximum number of cached rows (FIFO eviction) */
  private _maxRowCacheEntries = 10000;

  // ...........................................................................
  /** Reads a specific row from a database table */
  async readRow(table: string, rowHash: string): Promise<Rljson> {
    const key = table + '|' + rowHash;
    const useCache = !this._bypassRowCache();

    const cached = useCache ? this._rowCache.get(key) : undefined;
    if (cached) {
      return cached;
    }

    // Coalesce concurrent reads of the same row
    const inFlight = this._rowReadsInFlight.get(key);
    if (inFlight) {
      return inFlight;
    }

    const read = this._io
      .readRows({
        table,
        where: { _hash: rowHash },
      })
      .then((result) => {
        // Only cache successful single-row lookups
        if (useCache && result[table]?._data?.length === 1) {
          if (this._rowCache.size >= this._maxRowCacheEntries) {
            const oldest = this._rowCache.keys().next().value as string;
            this._rowCache.delete(oldest);
          }
          this._rowCache.set(key, result);
        }
        return result;
      })
      .finally(() => {
        this._rowReadsInFlight.delete(key);
      });

    this._rowReadsInFlight.set(key, read);
    return read;
  }

  // ...........................................................................
  async readRows(
    table: string,
    where: { [column: string]: JsonValue },
  ): Promise<Rljson> {
    return await this._io.readRows({ table, where });
  }

  // ...........................................................................
  /**
   * Row cache of batch reads: 'table|hash' → row. Rows are immutable,
   * so entries can never become stale (FIFO bounded).
   */
  private readonly _batchRowCache = new Map<string, Json>();

  /** Maximum number of cached batch rows (FIFO eviction) */
  private _maxBatchRowCacheEntries = 10000;

  private _batchRowCacheSet(key: string, row: Json): void {
    if (this._batchRowCache.size >= this._maxBatchRowCacheEntries) {
      const oldest = this._batchRowCache.keys().next().value as string;
      this._batchRowCache.delete(oldest);
    }
    this._batchRowCache.set(key, row);
  }

  /**
   * Reads many rows by content hash in as few requests as possible.
   * Uses the io's optional readRowsByHashes when available and falls
   * back to per-hash reads (served by the row cache) otherwise. Hashes
   * without a row are absent from the result.
   * @param table - The table to read from
   * @param hashes - The content hashes to read
   * @returns A map of hash to row
   */
  async readRowsByHashes(
    table: string,
    hashes: string[],
  ): Promise<Map<string, Json>> {
    const result = new Map<string, Json>();
    const missing: string[] = [];
    const seen = new Set<string>();
    const useCache = !this._bypassRowCache();

    for (const hash of hashes) {
      if (seen.has(hash)) continue;
      seen.add(hash);
      const cached = useCache
        ? this._batchRowCache.get(table + '|' + hash)
        : undefined;
      if (cached) {
        result.set(hash, cached);
      } else {
        missing.push(hash);
      }
    }

    if (missing.length === 0) {
      return result;
    }

    if (this._io.readRowsByHashes) {
      const fetched = await this._io.readRowsByHashes({
        table,
        hashes: missing,
      });
      for (const row of fetched[table]._data as Json[]) {
        const hash = (row as any)._hash as string;
        result.set(hash, row);
        if (useCache) this._batchRowCacheSet(table + '|' + hash, row);
      }
    } else {
      // Fallback: per-hash reads through the cached, coalescing readRow
      await Promise.all(
        missing.map(async (hash) => {
          const {
            [table]: { _data: rows },
          } = await this.readRow(table, hash);
          const row = (rows as Json[])[0];
          if (row) {
            result.set(hash, row);
            if (useCache) this._batchRowCacheSet(table + '|' + hash, row);
          }
        }),
      );
    }

    return result;
  }
}
