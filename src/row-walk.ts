// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { Io } from '@rljson/io';
import { isSliceIdKey, Rljson, TableCfg } from '@rljson/rljson';

/** A row as read from the store. */
export type Row = Record<string, unknown>;

/** Content types whose rows are looked up first when a ref is located. */
const headTypes = new Set(['editHistory', 'insertHistory']);

/** Content types that never hold a ref's data. */
const metaTypes = new Set(['tableCfgs', 'revisions']);

// .............................................................................
/**
 * The hashes a ref may name: itself, then the part after its last `:`.
 * @param ref - The ref.
 * @returns One or two hashes.
 */
export const refCandidates = (ref: string): string[] => {
  const at = ref.lastIndexOf(':');
  const suffix = at < 0 ? '' : ref.slice(at + 1);
  return suffix.length > 0 && suffix !== ref ? [ref, suffix] : [ref];
};

// .............................................................................
/**
 * The table configs of a store, the newest version of each table — the one
 * with the most columns.
 * @param io - The store.
 * @returns Table key → config.
 */
export const newestTableCfgs = async (
  io: Io,
): Promise<Map<string, TableCfg>> => {
  const result = new Map<string, TableCfg>();
  for (const cfg of await io.rawTableCfgs()) {
    const known = result.get(cfg.key);
    if (!known || cfg.columns.length > known.columns.length) {
      result.set(cfg.key, cfg);
    }
  }
  return result;
};

// .............................................................................
/**
 * Reads rows of one table by their hashes, from the store itself: no cache,
 * so a row the store lost is missing again. A table the store lacks, or one
 * it cannot read, has none of them.
 * @param io - The store.
 * @param table - The table.
 * @param hashes - The hashes.
 * @returns Hash → row, for the rows found.
 */
export const readRows = async (
  io: Io,
  table: string,
  hashes: string[],
): Promise<Map<string, Row>> => {
  const rows = new Map<string, Row>();
  if (hashes.length === 0 || !(await io.tableExists(table))) return rows;
  const collect = (result: Rljson) => {
    const data = (result[table] as { _data?: Row[] } | undefined)?._data;
    for (const found of data ?? []) rows.set(found['_hash'] as string, found);
  };
  try {
    if (io.readRowsByHashes) {
      collect(await io.readRowsByHashes({ table, hashes }));
    } else {
      for (const hash of hashes) {
        collect(await io.readRows({ table, where: { _hash: hash } }));
      }
    }
  } catch {
    // Unreadable: every row of it counts as missing.
  }
  return rows;
};

// .............................................................................
/**
 * Finds the row a ref names, in every table of the store, those of type
 * `editHistory` and `insertHistory` first.
 * @param io - The store.
 * @param candidates - The hashes the ref may name, in order.
 * @param cfgs - The table configs.
 * @returns Where the row is, or undefined.
 */
export const locateRow = async (
  io: Io,
  candidates: string[],
  cfgs: Map<string, TableCfg>,
): Promise<{ table: string; hash: string } | undefined> => {
  const tables = [...cfgs.values()]
    .filter((cfg) => !metaTypes.has(cfg.type))
    .sort(
      (a, b) => Number(headTypes.has(b.type)) - Number(headTypes.has(a.type)),
    )
    .map((cfg) => cfg.key);

  for (const hash of candidates) {
    for (const table of tables) {
      const rows = await readRows(io, table, [hash]);
      if (rows.has(hash)) return { table, hash };
    }
  }
  return undefined;
};

// .............................................................................
/**
 * Every row a row references:
 *
 * - the reference columns a table's config declares (`ColumnCfg.ref`), with a
 *   hash, a list of hashes, or objects with a `ref`
 * - `previous` of edit histories and multi edits, `children` of trees
 * - `base`, the slice ids row and the components a layer adds
 * - the slice ids row and the layers of a cake, `base` of slice ids
 * - the row an insert history row names (`<table>Ref` → `<table>`)
 *
 * Blobs are not followed: no column says it holds a blob id.
 * @param table - The row's table.
 * @param row - The row.
 * @param cfg - The table's config, if the store has one.
 * @returns Pairs of table and hash.
 */
export const refsOfRow = (
  table: string,
  row: Row,
  cfg: TableCfg | undefined,
): Array<[string, string]> => {
  const refs: Array<[string, string]> = [];
  const add = (target: unknown, hash: unknown) => {
    if (typeof target !== 'string' || target.length === 0) return;
    if (typeof hash !== 'string' || hash.length === 0) return;
    refs.push([target, hash]);
  };
  const addEach = (target: unknown, value: unknown) => {
    if (Array.isArray(value)) {
      for (const item of value) addEach(target, item);
    } else if (value !== null && typeof value === 'object') {
      add(target, (value as { ref?: unknown }).ref);
    } else {
      add(target, value);
    }
  };

  switch (cfg?.type) {
    case 'insertHistory': {
      // Its declared reference names a multi edits table; the value is the
      // hash of a row of the table the history belongs to.
      const base = table.slice(0, -'InsertHistory'.length);
      add(base, row[`${base}Ref`]);
      return refs;
    }
    case 'trees':
      addEach(table, row['children']);
      break;
    case 'editHistory':
    case 'multiEdits':
      addEach(table, row['previous']);
      break;
    case 'layers':
      add(table, row['base']);
      add(row['sliceIdsTable'], row['sliceIdsTableRow']);
      for (const [sliceId, ref] of Object.entries((row['add'] ?? {}) as Row)) {
        // Hashing puts a `_hash` into the nested object, too.
        if (isSliceIdKey(sliceId)) add(row['componentsTable'], ref);
      }
      break;
    case 'cakes':
      add(row['sliceIdsTable'], row['sliceIdsRow']);
      for (const [layerTable, ref] of Object.entries(
        (row['layers'] ?? {}) as Row,
      )) {
        if (!layerTable.startsWith('_')) add(layerTable, ref);
      }
      break;
    case 'sliceIds':
      add(table, row['base']);
      break;
  }

  for (const column of cfg?.columns ?? []) {
    if (column.ref) addEach(column.ref.tableKey, row[column.key]);
  }
  return refs;
};
