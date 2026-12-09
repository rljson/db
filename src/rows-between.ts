// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { Io } from '@rljson/io';
import { Rljson, TableCfg } from '@rljson/rljson';

import {
  locateRow,
  newestTableCfgs,
  readRows,
  refCandidates,
  refsOfRow,
  Row,
} from './row-walk.ts';

/** Where a walk starts: a table and a hash. */
type Root = { table: string; hash: string };

// #############################################################################
/**
 * Finds the rows under a ref that are not under another ref, reading only
 * one store.
 *
 * Both refs are located in any table of the store, as `MissingRows` does.
 * The rows under `previous` are walked first; the walk from `next` then stops
 * at every row `previous` has, so a subtree both share is not entered. The
 * rows are followed as `MissingRows` follows them.
 */
export class RowsBetween {
  // ...........................................................................
  /**
   * Creates the walk over one store.
   * @param _io - The store that holds both refs. Pass a local one.
   */
  constructor(private readonly _io: Io) {}

  // ...........................................................................
  /**
   * The rows under `next` that are not under `previous`.
   * @param next - The new ref.
   * @param previous - The ref of the predecessor. Without one, every row
   * under `next` is returned.
   * @returns The rows, as Rljson, by table.
   * @throws Error if a ref is in no table, or if the store lacks rows under
   * `next`.
   */
  async of(next: string, previous?: string): Promise<Rljson> {
    const cfgs = await newestTableCfgs(this._io);

    const known = new Set<string>();
    if (previous !== undefined) {
      const root = await this._locate(previous, cfgs);
      await this._walk(root, cfgs, new Set(), (_, hash) => known.add(hash));
    }

    const result = new Map<string, Row[]>();
    const missing = await this._walk(
      await this._locate(next, cfgs),
      cfgs,
      known,
      (table, _, row) => {
        const rows = result.get(table) ?? [];
        rows.push(row);
        result.set(table, rows);
      },
    );

    if (missing.length > 0) {
      throw new Error(
        `RowsBetween: The store lacks ${missing.length} rows under ` +
          `"${next}": ${missing.slice(0, 10).join(', ')}`,
      );
    }

    const rljson: Record<string, unknown> = {};
    for (const [table, rows] of result) {
      rljson[table] = { _type: cfgs.get(table)!.type, _data: rows };
    }
    return rljson as Rljson;
  }

  // ######################
  // Private
  // ######################

  // ...........................................................................
  /**
   * Finds the row a ref names.
   * @param ref - The ref.
   * @param cfgs - The table configs.
   * @returns Where the row is.
   * @throws Error if no table has it.
   */
  private async _locate(
    ref: string,
    cfgs: Map<string, TableCfg>,
  ): Promise<Root> {
    const root = await locateRow(this._io, refCandidates(ref), cfgs);
    if (!root) {
      throw new Error(`RowsBetween: No table of the store has "${ref}".`);
    }
    return root;
  }

  // ...........................................................................
  /**
   * Walks the rows under a root breadth first, one read per table and level.
   * @param root - Where to start.
   * @param cfgs - The table configs.
   * @param stop - Hashes not to enter.
   * @param visit - Called for every row found.
   * @returns The rows the store lacks, as `table/hash`.
   */
  private async _walk(
    root: Root,
    cfgs: Map<string, TableCfg>,
    stop: Set<string>,
    visit: (table: string, hash: string, row: Row) => void,
  ): Promise<string[]> {
    const missing: string[] = [];
    const visited = new Set<string>(stop);
    let frontier = new Map<string, Set<string>>([
      [root.table, new Set([root.hash])],
    ]);

    while (frontier.size > 0) {
      const next = new Map<string, Set<string>>();
      for (const [table, hashes] of frontier) {
        const todo = [...hashes].filter((hash) => !visited.has(hash));
        for (const hash of todo) visited.add(hash);
        const rows = await readRows(this._io, table, todo);
        for (const hash of todo) {
          const row = rows.get(hash);
          if (row === undefined) {
            missing.push(`${table}/${hash}`);
            continue;
          }
          visit(table, hash, row);
          for (const [childTable, childHash] of refsOfRow(
            table,
            row,
            cfgs.get(table),
          )) {
            if (visited.has(childHash)) continue;
            const childHashes = next.get(childTable) ?? new Set<string>();
            childHashes.add(childHash);
            next.set(childTable, childHashes);
          }
        }
      }
      frontier = next;
    }

    return missing;
  }
}

// .............................................................................
/**
 * The rows under `next` that are not under `previous`, read from one store.
 * @param io - The store that holds both refs.
 * @param next - The new ref.
 * @param previous - The ref of the predecessor, if there is one.
 * @returns The rows, as Rljson, by table.
 */
export const rowsBetween = (
  io: Io,
  next: string,
  previous?: string,
): Promise<Rljson> => new RowsBetween(io).of(next, previous);
