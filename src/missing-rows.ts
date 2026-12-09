// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { Io } from '@rljson/io';

import {
  locateRow,
  newestTableCfgs,
  readRows,
  refCandidates,
  refsOfRow,
} from './row-walk.ts';

// .............................................................................
/** A row a store lacks. */
export interface MissingRow {
  /** The table it belongs in. Absent when not even the ref's row was found. */
  table?: string;

  /** Its hash. */
  hash: string;
}

// .............................................................................
/** Options of {@link MissingRows}. */
export interface MissingRowsOptions {
  /**
   * How many row hashes are remembered as complete before the memory is
   * cleared and filled again. Default 1 000 000.
   */
  maxRemembered?: number;
}

// #############################################################################
/**
 * Finds the rows under a ref that a store lacks, reading only that store.
 *
 * A ref names a row by its hash: as it is, or — when that row is not found —
 * by the part after its last `:`, so a ref may carry a prefix such as a
 * collection name. The row is looked up in every table of the store, those
 * of type `editHistory` and `insertHistory` first. From there every row it
 * references is followed, in every table:
 *
 * - the reference columns a table's config declares (`ColumnCfg.ref`), with a
 *   hash, a list of hashes, or objects with a `ref`
 * - `previous` of edit histories and multi edits, `children` of trees
 * - `base`, the slice ids row and the components a layer adds
 * - the slice ids row and the layers of a cake, `base` of slice ids
 * - the row an insert history row names (`<table>Ref` → `<table>`)
 *
 * Blobs are not followed: no column says it holds a blob id.
 *
 * A subtree found complete is remembered by its rows' hashes, so the next
 * ref walks only the rows it adds.
 */
export class MissingRows {
  private readonly _complete = new Set<string>();
  private readonly _maxRemembered: number;

  // ...........................................................................
  /**
   * Creates the walk over one store.
   * @param _io - The store. Pass a local one: every row is read from it.
   * @param options - Bounds.
   */
  constructor(
    private readonly _io: Io,
    options: MissingRowsOptions = {},
  ) {
    this._maxRemembered = options.maxRemembered ?? 1_000_000;
  }

  // ...........................................................................
  /**
   * Whether the store holds every row under a ref.
   * @param ref - The ref.
   * @returns True when nothing is missing.
   */
  async holds(ref: string): Promise<boolean> {
    return (await this.of(ref, 1)).length === 0;
  }

  // ...........................................................................
  /**
   * The rows under a ref the store lacks.
   * @param ref - The ref.
   * @param limit - Stop after this many. Default: find them all.
   * @returns The missing rows, empty when the store holds the ref completely.
   */
  async of(ref: string, limit = Infinity): Promise<MissingRow[]> {
    const candidates = refCandidates(ref);
    if (candidates.some((hash) => this._complete.has(hash))) return [];

    const cfgs = await newestTableCfgs(this._io);
    const root = await locateRow(this._io, candidates, cfgs);
    if (root === undefined) return [{ hash: ref }];

    const missing: MissingRow[] = [];
    const visited = new Set<string>();
    let frontier = new Map<string, Set<string>>([
      [root.table, new Set([root.hash])],
    ]);

    while (frontier.size > 0) {
      const next = new Map<string, Set<string>>();
      const follow = (table: string, hash: string) => {
        if (this._complete.has(hash) || visited.has(hash)) return;
        const hashes = next.get(table) ?? new Set<string>();
        hashes.add(hash);
        next.set(table, hashes);
      };

      for (const [table, hashes] of frontier) {
        const todo = [...hashes].filter((hash) => !visited.has(hash));
        for (const hash of todo) visited.add(hash);
        const rows = await readRows(this._io, table, todo);
        for (const hash of todo) {
          const row = rows.get(hash);
          if (row === undefined) {
            missing.push({ table, hash });
            if (missing.length >= limit) return missing;
            continue;
          }
          for (const [childTable, childHash] of refsOfRow(
            table,
            row,
            cfgs.get(table),
          )) {
            follow(childTable, childHash);
          }
        }
      }
      frontier = next;
    }

    if (missing.length === 0) this._remember(visited);
    return missing;
  }

  // ######################
  // Private
  // ######################

  // ...........................................................................
  /**
   * Remembers rows whose subtrees are complete.
   * @param hashes - Their hashes.
   */
  private _remember(hashes: Set<string>): void {
    if (this._complete.size + hashes.size > this._maxRemembered) {
      this._complete.clear();
    }
    for (const hash of hashes) this._complete.add(hash);
  }
}
