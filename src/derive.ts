// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { hip } from '@rljson/hash';
import { Io } from '@rljson/io';
import { Json } from '@rljson/json';
import {
  Cake,
  ContentType,
  isSliceIdKey,
  Layer,
  LayerAssignments,
  mergeLayer,
  mergeSliceIds,
  Ref,
  Revision,
  Rljson,
  SliceId,
  SliceIds,
  TableCfg,
  TableKey,
} from '@rljson/rljson';

// .............................................................................
/** The result of a derivation. */
export interface Derived {
  /**
   * The ref of the derived row. It is the ref of `previous` when nothing
   * changed, the ref of `next` when `next` could not be derived, and the
   * ref of a new row otherwise.
   */
  ref: Ref;

  /**
   * The rows the derivation created, by table. Rows that existed before are
   * not in it. Write them next to `next` to read the derived row.
   */
  rows: Rljson;
}

/** A row as read from the store. */
type Row = Json & { _hash?: string };

// #############################################################################
/**
 * Derives rows against their predecessors, so that a derived row stores only
 * the difference.
 *
 * All rows are read from one store, which holds `previous` and `next`. The
 * derived rows resolve to the same data as `next`:
 *
 * - a slice ids row gets `base` → `previous`, `add` and `remove`
 * - a layer gets `base` → `previous`, `add` for new and changed assignments
 *   and `remove` for dropped ones, and points to the derived slice ids row
 * - a cake gets the derived slice ids row and derived layers
 * - a component is not derived itself; its references are followed, and it
 *   gets a new row only when a child got a new ref
 *
 * An unchanged child, the same ref on both sides, is taken over as it is.
 * A row of another content type, or one whose tables differ from those of
 * its predecessor, is taken over as `next` and travels whole.
 */
export class Derivation {
  private readonly _rows = new Map<
    TableKey,
    { type: ContentType; rows: Map<string, Row> }
  >();
  private readonly _done = new Map<string, Promise<Ref>>();
  private _cfgs?: Promise<Map<TableKey, TableCfg>>;

  // ...........................................................................
  /**
   * Creates a derivation over one store.
   * @param _io - The store that holds `previous` and `next`
   */
  constructor(private readonly _io: Io) {}

  // ...........................................................................
  /**
   * The rows created so far, by table.
   * @returns The rows as Rljson
   */
  rows(): Rljson {
    const result: Record<string, unknown> = {};
    for (const [table, { type, rows }] of this._rows) {
      result[table] = { _type: type, _data: [...rows.values()] };
    }
    return result as Rljson;
  }

  // ...........................................................................
  /**
   * Derives a row of slice ids against its predecessor.
   * @param table - The slice ids table
   * @param previous - The ref of the predecessor
   * @param next - The ref of the new row
   * @returns The ref of the derived row
   */
  sliceIds(table: TableKey, previous: Ref, next: Ref): Promise<Ref> {
    return this._once('sliceIds', table, previous, next, async () => {
      const before = await this._resolveSliceIds(table, previous);
      const after = await this._resolveSliceIds(table, next);
      const beforeSet = new Set(before);
      const afterSet = new Set(after);
      const add = after.filter((id) => !beforeSet.has(id));
      const remove = before.filter((id) => !afterSet.has(id));
      if (add.length === 0 && remove.length === 0) return previous;

      const row: SliceIds = { base: previous, add };
      if (remove.length > 0) row.remove = remove;
      return this._create('sliceIds', table, row);
    });
  }

  // ...........................................................................
  /**
   * Derives a layer against its predecessor. Its slice ids row is derived
   * against the slice ids row of the predecessor, and changed components
   * are derived against the components they replace.
   * @param table - The layers table
   * @param previous - The ref of the predecessor
   * @param next - The ref of the new layer
   * @returns The ref of the derived layer
   */
  layer(table: TableKey, previous: Ref, next: Ref): Promise<Ref> {
    return this._once('layers', table, previous, next, async () => {
      const before = (await this._row(table, previous)) as unknown as Layer;
      const after = (await this._row(table, next)) as unknown as Layer;
      if (
        before.sliceIdsTable !== after.sliceIdsTable ||
        before.componentsTable !== after.componentsTable
      ) {
        return next;
      }

      const sliceIdsRow = await this.sliceIds(
        after.sliceIdsTable,
        before.sliceIdsTableRow,
        after.sliceIdsTableRow,
      );

      const beforeAdd = await this._resolveLayer(table, previous);
      const afterAdd = await this._resolveLayer(table, next);
      const add: LayerAssignments = {};
      for (const [sliceId, ref] of Object.entries(afterAdd)) {
        const old = beforeAdd[sliceId];
        if (old === ref) continue;
        add[sliceId] =
          old === undefined
            ? ref
            : await this.component(after.componentsTable, old, ref);
      }
      const remove: LayerAssignments = {};
      for (const [sliceId, ref] of Object.entries(beforeAdd)) {
        if (!(sliceId in afterAdd)) remove[sliceId] = ref;
      }

      const unchanged =
        Object.keys(add).length === 0 &&
        Object.keys(remove).length === 0 &&
        sliceIdsRow === before.sliceIdsTableRow;
      if (unchanged) return previous;

      const row: Layer = {
        base: previous,
        sliceIdsTable: after.sliceIdsTable,
        sliceIdsTableRow: sliceIdsRow,
        componentsTable: after.componentsTable,
        add,
      };
      if (Object.keys(remove).length > 0) row.remove = remove;
      return this._create('layers', table, row);
    });
  }

  // ...........................................................................
  /**
   * Derives a cake against its predecessor: its slice ids row first, then
   * every layer the predecessor has as well. A layer new in the cake is
   * taken over. Afterwards the keys of every layer on the slice ids of the
   * cake must equal these slice ids.
   * @param table - The cakes table
   * @param previous - The ref of the predecessor
   * @param next - The ref of the new cake
   * @returns The ref of the derived cake
   * @throws Error if a derived layer does not cover the slice ids of the cake
   */
  cake(table: TableKey, previous: Ref, next: Ref): Promise<Ref> {
    return this._once('cakes', table, previous, next, async () => {
      const before = (await this._row(table, previous)) as unknown as Cake;
      const after = (await this._row(table, next)) as unknown as Cake;
      if (before.sliceIdsTable !== after.sliceIdsTable) return next;

      const sliceIdsRow = await this.sliceIds(
        after.sliceIdsTable,
        before.sliceIdsRow,
        after.sliceIdsRow,
      );

      const layers: Record<TableKey, Ref> = {};
      for (const [layerTable, ref] of Object.entries(after.layers)) {
        if (layerTable.startsWith('_')) continue;
        const old = before.layers[layerTable];
        layers[layerTable] =
          old === undefined ? ref : await this.layer(layerTable, old, ref);
      }

      await this._checkSliceIds(after.sliceIdsTable, sliceIdsRow, layers);

      const row: Cake = {
        ...this._withoutHash(after),
        sliceIdsRow,
        layers,
      } as Cake;
      const ref = this._ref(row);
      return ref === previous ? previous : this._create('cakes', table, row);
    });
  }

  // ...........................................................................
  /**
   * Derives a row against its predecessor, whatever its table: the entry
   * point. Cakes, layers and slice ids are derived. A component follows its
   * reference columns and derives each changed child against the child it
   * replaces; in a list of references, a child is paired with the old entry
   * that names the same slice ids itself, with the old entry a layer assigns
   * to the same slice id, or else with the entry a revision row names as its
   * predecessor. A child without any of them is taken over.
   * @param table - The table of both rows
   * @param previous - The ref of the predecessor
   * @param next - The ref of the new row
   * @returns The ref of the derived row
   */
  async component(table: TableKey, previous: Ref, next: Ref): Promise<Ref> {
    if (previous === next) return previous;

    const cfg = (await this._tableCfgs()).get(table);
    switch (cfg?.type) {
      case 'cakes':
        return this.cake(table, previous, next);
      case 'layers':
        return this.layer(table, previous, next);
      case 'sliceIds':
        return this.sliceIds(table, previous, next);
      case 'components':
        break;
      default:
        return next;
    }

    const refColumns = cfg.columns.filter((column) => column.ref);
    if (refColumns.length === 0) return next;

    return this._once('components', table, previous, next, async () => {
      const before = await this._row(table, previous);
      const after = await this._row(table, next);
      const row: Record<string, unknown> = this._withoutHash(after);
      let changed = false;

      for (const column of refColumns) {
        const target = column.ref!.tableKey;
        const derived = await this._deriveValue(
          target,
          before[column.key],
          after[column.key],
        );
        if (derived !== after[column.key]) {
          row[column.key] = derived;
          changed = true;
        }
      }

      return changed ? this._create('components', table, row as Json) : next;
    });
  }

  // ######################
  // Private
  // ######################

  // ...........................................................................
  /**
   * Derives the value of a reference column: a ref, a list of refs, or
   * objects with a `ref`.
   * @param table - The table the column refers to
   * @param before - The value of the predecessor
   * @param after - The value of the new row
   * @returns The derived value, the same object if nothing changed
   */
  private async _deriveValue(
    table: TableKey,
    before: unknown,
    after: unknown,
  ): Promise<unknown> {
    if (typeof after === 'string') {
      return typeof before === 'string'
        ? this.component(table, before, after)
        : after;
    }

    if (Array.isArray(after)) {
      const olds = Array.isArray(before) ? before : [];
      const oldRefs = new Set(olds.map(refOf).filter(isRef));
      let changed = false;
      const result: unknown[] = [];
      for (const entry of after) {
        const ref = refOf(entry);
        if (!isRef(ref) || oldRefs.has(ref)) {
          result.push(entry);
          continue;
        }
        const old =
          sameSliceIdsIn(entry, olds) ??
          (await this._sameSliceIdIn(table, ref, oldRefs)) ??
          (await this._predecessorIn(table, ref, oldRefs));
        const derived =
          old === undefined ? ref : await this.component(table, old, ref);
        if (derived === ref) {
          result.push(entry);
        } else {
          changed = true;
          result.push(
            typeof entry === 'string'
              ? derived
              : { ...(entry as object), ref: derived },
          );
        }
      }
      return changed ? result : after;
    }

    if (after !== null && typeof after === 'object') {
      const ref = refOf(after);
      const old = refOf(before);
      if (!isRef(ref) || !isRef(old)) return after;
      const derived = await this.component(table, old, ref);
      return derived === ref ? after : { ...after, ref: derived };
    }

    return after;
  }

  // ...........................................................................
  /**
   * The entry of a list that a layer assigns to a slice id the new entry has
   * too: the slice id is the identity of a row in Rljson.
   * @param table - The table of the entries
   * @param successor - The new entry
   * @param candidates - The entries of the old list
   * @returns The entry with the same slice id, or undefined
   */
  private async _sameSliceIdIn(
    table: TableKey,
    successor: Ref,
    candidates: Set<string>,
  ): Promise<Ref | undefined> {
    const sliceIdsOf = new Map<string, Set<string>>();
    for (const cfg of (await this._tableCfgs()).values()) {
      if (cfg.type !== 'layers') continue;
      const layers = await this._readWhere(cfg.key, { componentsTable: table });
      for (const layer of layers as unknown as Layer[]) {
        for (const [sliceId, ref] of Object.entries(layer.add)) {
          if (!isSliceIdKey(sliceId)) continue;
          const ids = sliceIdsOf.get(ref as string) ?? new Set<string>();
          ids.add(sliceId);
          sliceIdsOf.set(ref as string, ids);
        }
      }
    }

    const own = sliceIdsOf.get(successor);
    if (!own) return undefined;
    for (const candidate of candidates) {
      const ids = sliceIdsOf.get(candidate);
      if (ids && [...ids].some((id) => own.has(id))) return candidate;
    }
    return undefined;
  }

  // ...........................................................................
  /**
   * The entry of a list that a revision row names as the predecessor of a
   * ref.
   * @param table - The table of the entries
   * @param successor - The new entry
   * @param candidates - The entries of the old list
   * @returns The predecessor, or undefined if no revision row names one
   */
  private async _predecessorIn(
    table: TableKey,
    successor: Ref,
    candidates: Set<string>,
  ): Promise<Ref | undefined> {
    for (const cfg of (await this._tableCfgs()).values()) {
      if (cfg.type !== 'revisions') continue;
      const rows = await this._readWhere(cfg.key, { successor });
      for (const revision of rows as unknown as Revision[]) {
        if (revision.table !== table) continue;
        if (candidates.has(revision.predecessor)) return revision.predecessor;
      }
    }
    return undefined;
  }

  // ...........................................................................
  /**
   * Checks that the derived layers on the slice ids row of a cake assign
   * exactly the slice ids of the cake.
   * @param sliceIdsTable - The slice ids table of the cake
   * @param sliceIdsRow - The derived slice ids row of the cake
   * @param layers - The derived layers of the cake
   */
  private async _checkSliceIds(
    sliceIdsTable: TableKey,
    sliceIdsRow: Ref,
    layers: Record<TableKey, Ref>,
  ): Promise<void> {
    const sliceIds = [
      ...(await this._resolveSliceIds(sliceIdsTable, sliceIdsRow)),
    ].sort();
    for (const [table, ref] of Object.entries(layers)) {
      const layer = (await this._row(table, ref)) as unknown as Layer;
      if (layer.sliceIdsTableRow !== sliceIdsRow) continue;
      const keys = Object.keys(await this._resolveLayer(table, ref)).sort();
      if (keys.join('\n') !== sliceIds.join('\n')) {
        throw new Error(
          `Derivation: The layer ${ref} of table "${table}" does not assign ` +
            `the slice ids of its cake.`,
        );
      }
    }
  }

  // ...........................................................................
  /**
   * Runs a derivation once per pair of rows, and returns the same result
   * for the same pair.
   * @param type - The content type
   * @param table - The table
   * @param previous - The predecessor
   * @param next - The new row
   * @param run - Derives the pair
   * @returns The ref of the derived row
   */
  private _once(
    type: ContentType,
    table: TableKey,
    previous: Ref,
    next: Ref,
    run: () => Promise<Ref>,
  ): Promise<Ref> {
    if (previous === next) return Promise.resolve(previous);
    const key = `${type}\n${table}\n${previous}\n${next}`;
    let result = this._done.get(key);
    if (!result) {
      result = run();
      this._done.set(key, result);
    }
    return result;
  }

  // ...........................................................................
  /**
   * Resolves a row of slice ids along its `base` chain.
   * @param table - The slice ids table
   * @param ref - The row
   * @returns The slice ids
   */
  private async _resolveSliceIds(
    table: TableKey,
    ref: Ref,
  ): Promise<SliceId[]> {
    const row = (await this._row(table, ref)) as unknown as SliceIds;
    const base = row.base ? await this._resolveSliceIds(table, row.base) : [];
    return mergeSliceIds(base, row);
  }

  // ...........................................................................
  /**
   * Resolves a layer along its `base` chain.
   * @param table - The layers table
   * @param ref - The layer
   * @returns The assignments
   */
  private async _resolveLayer(
    table: TableKey,
    ref: Ref,
  ): Promise<LayerAssignments> {
    const row = (await this._row(table, ref)) as unknown as Layer;
    const base = row.base ? await this._resolveLayer(table, row.base) : {};
    return mergeLayer(base, row);
  }

  // ...........................................................................
  /**
   * Reads a row, first from the rows created, then from the store.
   * @param table - The table
   * @param ref - The hash of the row
   * @returns The row
   * @throws Error if the row is in neither
   */
  private async _row(table: TableKey, ref: Ref): Promise<Row> {
    const created = this._rows.get(table)?.rows.get(ref);
    if (created) return created;
    const [row] = await this._readWhere(table, { _hash: ref });
    if (!row) {
      throw new Error(
        `Derivation: The table "${table}" has no row with hash "${ref}".`,
      );
    }
    return row;
  }

  // ...........................................................................
  /**
   * Reads the rows of a table that match a condition.
   * @param table - The table
   * @param where - The condition
   * @returns The rows
   */
  private async _readWhere(
    table: TableKey,
    where: Record<string, string>,
  ): Promise<Row[]> {
    const result = await this._io.readRows({ table, where });
    return result[table]._data as Row[];
  }

  // ...........................................................................
  /**
   * Hashes a row, adds it to the rows created and returns its ref.
   * @param type - The content type of the table
   * @param table - The table
   * @param row - The row without hash
   * @returns The ref of the row
   */
  private _create(type: ContentType, table: TableKey, row: Json): Ref {
    const hashed = hashRow(row);
    const ref = hashed._hash as string;
    let created = this._rows.get(table);
    if (!created) {
      created = { type, rows: new Map() };
      this._rows.set(table, created);
    }
    created.rows.set(ref, hashed);
    return ref;
  }

  // ...........................................................................
  /**
   * The hash a row would get.
   * @param row - The row without hash
   * @returns The hash
   */
  private _ref(row: Json): Ref {
    return hashRow(row)._hash as string;
  }

  // ...........................................................................
  /**
   * A copy of a row without its hash.
   * @param row - The row
   * @returns The copy
   */
  private _withoutHash<T extends object>(row: T): Record<string, unknown> {
    const { _hash, ...rest } = row as Record<string, unknown>;
    void _hash;
    return rest;
  }

  // ...........................................................................
  /**
   * The table configs of the store, the newest version of each table.
   * @returns Table key → config
   */
  private _tableCfgs(): Promise<Map<TableKey, TableCfg>> {
    this._cfgs ??= (async () => {
      const result = new Map<TableKey, TableCfg>();
      // The version with the most columns is set last and wins
      const cfgs = [...(await this._io.rawTableCfgs())].sort(
        (a, b) => a.columns.length - b.columns.length,
      );
      for (const cfg of cfgs) result.set(cfg.key, cfg);
      return result;
    })();
    return this._cfgs;
  }
}

// .............................................................................
/**
 * Hashes a copy of a row, nested objects included.
 * @param row - The row
 * @returns The hashed copy
 */
const hashRow = (row: Json): Row =>
  hip<Row>(structuredClone(row) as Row, {
    inPlace: true,
    updateExistingHashes: true,
    throwOnWrongHashes: false,
  });

/**
 * The ref of an entry of a reference list: the entry itself, or its `ref`.
 * @param entry - The entry
 * @returns The ref, or undefined
 */
/**
 * The slice ids an entry of a list names next to its ref, as in
 * `{ ref, sliceIds }`.
 * @param entry - The entry
 * @returns The slice ids, empty for an entry without
 */
const sliceIdsOf = (entry: unknown): string[] => {
  const sliceIds =
    entry !== null && typeof entry === 'object'
      ? (entry as { sliceIds?: unknown }).sliceIds
      : undefined;
  return Array.isArray(sliceIds)
    ? sliceIds.filter((id): id is string => typeof id === 'string')
    : [];
};

/**
 * The ref of the old entry that names a slice id the new entry names too:
 * an entry like `{ ref, sliceIds }` carries its identity itself.
 * @param entry - The new entry
 * @param olds - The entries of the old list
 * @returns The ref of the old entry, or undefined
 */
const sameSliceIdsIn = (entry: unknown, olds: unknown[]): Ref | undefined => {
  const own = new Set(sliceIdsOf(entry));
  if (own.size === 0) return undefined;
  for (const old of olds) {
    const ref = refOf(old);
    if (isRef(ref) && sliceIdsOf(old).some((id) => own.has(id))) return ref;
  }
  return undefined;
};

const refOf = (entry: unknown): unknown =>
  entry !== null && typeof entry === 'object'
    ? (entry as { ref?: unknown }).ref
    : entry;

/**
 * Whether a value is a ref.
 * @param value - The value
 * @returns True for a non-empty string
 */
const isRef = (value: unknown): value is Ref =>
  typeof value === 'string' && value.length > 0;

// .............................................................................
/**
 * Derives a row of slice ids against its predecessor.
 * @param io - The store that holds both rows
 * @param table - The slice ids table
 * @param previous - The ref of the predecessor
 * @param next - The ref of the new row
 * @returns The ref of the derived row and the rows created
 */
export const deriveSliceIds = async (
  io: Io,
  table: TableKey,
  previous: Ref,
  next: Ref,
): Promise<Derived> => {
  const derivation = new Derivation(io);
  const ref = await derivation.sliceIds(table, previous, next);
  return { ref, rows: derivation.rows() };
};

/**
 * Derives a layer against its predecessor.
 * @param io - The store that holds both layers
 * @param table - The layers table
 * @param previous - The ref of the predecessor
 * @param next - The ref of the new layer
 * @returns The ref of the derived layer and the rows created
 */
export const deriveLayer = async (
  io: Io,
  table: TableKey,
  previous: Ref,
  next: Ref,
): Promise<Derived> => {
  const derivation = new Derivation(io);
  const ref = await derivation.layer(table, previous, next);
  return { ref, rows: derivation.rows() };
};

/**
 * Derives a cake against its predecessor.
 * @param io - The store that holds both cakes
 * @param table - The cakes table
 * @param previous - The ref of the predecessor
 * @param next - The ref of the new cake
 * @returns The ref of the derived cake and the rows created
 */
export const deriveCake = async (
  io: Io,
  table: TableKey,
  previous: Ref,
  next: Ref,
): Promise<Derived> => {
  const derivation = new Derivation(io);
  const ref = await derivation.cake(table, previous, next);
  return { ref, rows: derivation.rows() };
};

/**
 * Derives a row of any table against its predecessor, with every layer
 * below it.
 * @param io - The store that holds both rows
 * @param table - The table of both rows
 * @param previous - The ref of the predecessor
 * @param next - The ref of the new row
 * @returns The ref of the derived row and the rows created
 */
export const deriveComponent = async (
  io: Io,
  table: TableKey,
  previous: Ref,
  next: Ref,
): Promise<Derived> => {
  const derivation = new Derivation(io);
  const ref = await derivation.component(table, previous, next);
  return { ref, rows: derivation.rows() };
};
