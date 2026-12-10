# @rljson/db Architecture

This document provides a deep dive into the architecture, design patterns, and implementation details of @rljson/db.

## Table of Contents

- [Overview](#overview)
- [Architecture Layers](#architecture-layers)
- [Core Components](#core-components)
- [Data Flow](#data-flow)
- [Controller Pattern](#3-controller-pattern)
- [Route Resolution](#route-resolution)
- [Caching Strategy](#caching-strategy)
- [Tree Processing](#tree-processing)
- [Missing Rows](#missing-rows)
- [Join System](#join-system)
- [Multi-Edit System](#multi-edit-system)
- [Event Model](#event-model)
- [History Context](#history-context)
- [Design Decisions](#design-decisions)

## Overview

@rljson/db is a TypeScript-based database abstraction layer for content-addressed, hierarchical RLJSON data. It provides a high-level query interface on top of pluggable storage backends (`@rljson/io`).

### Key Characteristics

- **Content-Addressed**: All data identified by SHA-based content hashes
- **Immutable**: Data is never modified in place; all changes create new versions
- **Hierarchical**: Native support for tree structures and nested relationships
- **Type-Safe**: Full TypeScript support with strong typing
- **Version-Tracked**: Built-in insert history for time-travel queries
- **Storage-Agnostic**: Works with any `Io` implementation (memory, file, network)

## Architecture Layers

```text
┌─────────────────────────────────────────────┐
│              Application Layer              │
│         (User Queries & Mutations)          │
└──────────────────┬──────────────────────────┘
                   │
┌──────────────────▼──────────────────────────┐
│               Db Layer                      │
│  • Route Resolution                         │
│  • Query Planning                           │
│  • Caching                                  │
│  • Notification                             │
└──────────────────┬──────────────────────────┘
                   │
┌──────────────────▼──────────────────────────┐
│           Controller Layer                  │
│  • BaseController                           │
│  • TreeController (path-based expansion)    │
│  • CakeController                           │
│  • LayerController                          │
│  • ComponentController                      │
│  • SliceIdController                        │
└──────────────────┬──────────────────────────┘
                   │
┌──────────────────▼──────────────────────────┐
│              Core Layer                     │
│  • Table Management                         │
│  • Data Import/Export                       │
│  • Validation                               │
└──────────────────┬──────────────────────────┘
                   │
┌──────────────────▼──────────────────────────┐
│               Io Layer                      │
│  • IoMem (in-memory)                        │
│  • IoFile (file system)                     │
│  • IoMulti (redundant storage)              │
└─────────────────────────────────────────────┘
```

## Core Components

### 1. Db Class

The main entry point providing high-level query and mutation operations.

**Location**: `src/db.ts`

**Key Responsibilities**:

- Route parsing and resolution
- Query coordination across controllers
- Caching query results
- Insert operation orchestration
- Notification broadcasting

**Key Methods**:

```typescript
class Db {
  async get(
    route,
    where,
    filter?,
    sliceIds?,
    options?,
  ): Promise<ContainerWithControllers>;
  async insert(route, data, origin?, refs?): Promise<InsertHistoryRow[]>;
  async getInsertHistory(table, options?): Promise<InsertHistoryTable>;
  // ... internal methods
  async _get(
    route,
    where,
    controllers,
    filter,
    sliceIds,
    routeAccumulator,
    options,
  );
  async _getReferenceOfRouteSegment(segment): Promise<string>;
  async _resolveSliceIds(table, row): Promise<SliceId[]>;
}
```

**Data Structures**:

```typescript
type Container = {
  rljson: Rljson; // Table data indexed by table name
  tree: Json; // Hierarchical representation
  cell: Cell[]; // Path-value pairs for modifications
};

type Cell = {
  route: Route; // Full route to this cell
  value: JsonValue; // Current value
  row: JsonValue; // Parent row data
  path: Array<Array<string | number>>; // Path segments
};
```

### 2. Core Class

Low-level data management layer wrapping Io operations.

**Location**: `src/core.ts`

**Key Responsibilities**:

- Table creation and schema management
- Data import with validation
- Data export (dump operations)
- Reading/writing through Io layer

**Key Methods**:

```typescript
class Core {
  async createTableWithInsertHistory(tableCfg): Promise<void>;
  async createTablesFromData(data): Promise<void>;
  async createTable(tableCfg): Promise<void>;
  async import(data): Promise<void>;
  async dump(): Promise<Rljson>;
  async dumpTable(table): Promise<Rljson>;
  async tables(): Promise<Tables>;
  async readRows(params): Promise<Rljson>;
  async write(params): Promise<void>;
}
```

### 3. Controller Pattern

Controllers abstract table-specific operations and provide a uniform interface.

**Base Controller** (`src/controller/base-controller.ts`):

```typescript
abstract class Controller<N, R, T> {
  abstract init(): Promise<void>;
  abstract get(where, filter?, path?): Promise<Rljson>;
  abstract insert(command, value, origin?, refs?): Promise<InsertHistoryRow[]>;
  abstract table(): Promise<T>;
  abstract tableCfg(): TableCfg;
  abstract getChildRefs(hash): Promise<Ref[]>;
}
```

**Specialized Controllers**:

#### TreeController

Handles hierarchical tree structures with conditional children expansion.

**Critical Fix**: The `path` parameter controls whether children are expanded:

- `path === undefined`: WHERE clause query → Returns only requested node
- `path !== undefined`: Route navigation → Expands children recursively

```typescript
class TreeController extends Controller {
  async get(where, filter?, path?): Promise<Rljson> {
    // ... fetch tree node(s)

    const shouldExpandChildren = path !== undefined;

    if (!shouldExpandChildren) {
      // Return only requested node (prevents heap crash)
      return { [tableKey]: { _data: [tree], _type: 'trees' } };
    }

    // Expand children recursively
    for (const childRef of tree.children ?? []) {
      const child = await this.get(
        childRef,
        undefined,
        treeRoute.deeper().flat,
      );
      children.push(...child[tableKey]._data);
    }

    return { [tableKey]: { _data: [...children, tree], _type: 'trees' } };
  }
}
```

This design prevents infinite recursion when querying trees by hash while preserving navigation capabilities.

#### CakeController

Handles multi-dimensional cube data with slicing.

```typescript
class CakeController extends Controller {
  // Resolves sliceIds and components
  // Handles dimension-based queries
}
```

#### LayerController

Manages layered data with inheritance.

```typescript
class LayerController extends Controller {
  // Resolves base layers
  // Handles layer composition
}
```

## Data Flow

### Query Flow (db.get)

```text
1. Parse Route
   Route.fromFlat('/users/projects/tasks')
   ↓
2. Isolate Property Keys
   Extract hash references from route segments
   ↓
3. Index Controllers
   Create/cache controllers for each table in route
   ↓
4. Execute _get (Recursive)
   For each route segment:
   ├─ Fetch node data (via controller)
   ├─ Apply filters
   ├─ Resolve children (if not leaf)
   ├─ Recurse to deeper route
   └─ Merge results
   ↓
5. Build Container
   rljson: { users: {...}, projects: {...}, tasks: {...} }
   tree: nested structure
   cell: path-value pairs
   ↓
6. Cache Result
   Store in _cache map by route+where hash
   ↓
7. Return Container + Controllers
```

### Insert Flow (db.insert)

```text
1. Validate Route
   ↓
2. Index Controllers
   ↓
3. Execute _insert (Recursive)
   For each route segment:
   ├─ Get target controller
   ├─ Extract data for this level
   ├─ Call controller.insert()
   ├─ Get InsertHistoryRow
   ├─ Recurse to children
   └─ Collect history rows
   ↓
4. Notify Callbacks
   db.events.emitInsert: the insert observers of the route
   ↓
5. Return InsertHistoryRows
```

Every Io call of steps 2-3 passes the before-write hooks of `db.events`
(see [Event Model](#event-model)); a refusal aborts the insert.

## Event Model

`DbEvents` (`src/events/db-events.ts`) is the one place where code hangs
itself into reads and writes:

```text
caller (Db, Core, remote peer via db.ioFor)
   ↓
EventIo (src/events/event-io.ts) — context, depth
   ├─ read:  runBeforeRead  → refuse: throw / filter: drop rows, rehash table
   ├─ write: runBeforeWrite → refuse: throw / filter: drop rows
   │         Io.write
   │         emitAfterWrite (not awaited, errors reported)
   └─ table cfgs, content types, lifecycle: pass through
   ↓
wrapped Io (IoMem, IoMulti, …)
```

- `Db` wraps the `Io` given to its constructor in an `EventIo` with its own
  `context`; `Core` only sees the wrapped one. `db.ioFor(context)` wraps the
  same `Io` with another context.
- Without hooks, `EventIo` calls the wrapped `Io` directly.
- Order: priority descending, then registration order. Hooks run
  sequentially and are awaited; observers start in the same order and are
  not awaited.
- Loop protection: `event.io` is an `EventIo` one level deeper. Runs deeper
  than `maxDepth` throw `DbHookLoopError` before any hook runs. A hook that
  writes past `event.io` (e.g. through a captured `Db`) is not counted.
- `Notify` keeps its API and registers each callback as an insert observer
  of a route. `Db.insert` and `Db.insertTrees` call `notify.notify`, which
  calls `events.emitInsert`.
- A filter of a hook registered with `tables` applies only to those tables;
  a filtered table that carried a `_hash` is rehashed, and so is the
  surrounding Rljson.
- While before-read hooks are registered, `Db._cache` and the row caches of
  `Core` (`CoreOptions.bypassRowCache`) are neither read nor written: a
  cached result would skip hooks that decide anew on every read. Without
  read hooks, the caches work as before.
- `Db.clone(io)` creates a `Db` with an event model of its own, as before.

#### Cakes and layers derived from a previous version

A nested insert into a cake writes a delta, not a full copy. The previous
cake is the one the route refers to (`catalogs@<ref or timeId>/...`), or
else the stored row whose `_hash` the inserted cake carries (the tree a
`Join` builds from fetched data).

- The new cake takes over `sliceIdsTable`, `sliceIdsRow`, `id` and all
  untouched layers of the previous cake
- The new layer gets `base: <previous layer>` and only the edited items in
  `add`; untouched items are inherited through the base chain
- Without a stored previous version, only the given data is written

## History Context

Who or what caused a change is a `HistoryContext` of `@rljson/rljson`. It
lives on the history rows only; the data rows and their hashes do not change.

- **Writing.** `Db.historyContext(override?)` resolves the context of a
  change: the one passed to `insert`, `insertTrees` or
  `EditChainManager.append`, else the `context` of the `Db`, without undefined
  values. `_insert` puts it on the rows of every level before it notifies the
  observers, so the `Connector` sees it. `historyContextColumns` splits it into
  the columns `user` (a plain number) and `context` (the other keys): Rljson
  hashes every nested object, and a nested `{ user }` would cost about 50
  bytes per row instead of 9. `addEditHistory` applies the same to edit
  history entries.
- **Hooks.** The before-write hooks see the context of the `Db` (or of
  `ioFor`), not the context passed to one insert.
- **Sync.** The `Connector` sends `historyContextOf(row)` as `ctx` and hands a
  received, valid `ctx` to its listeners as `RefArrivalInfo.context`.
- **Short user IDs.** `UserIds` keeps a users table (`createUsersTableCfg`):
  the next short ID is the highest one plus one, assigned one call after the
  other; rows are never removed, so a short ID is never given twice. Of
  several rows of a user, the newest by insert history wins.
- **Index.** `HistoryIndex` reads the insert history of the tables it is given
  once and follows `afterInsert` from then on. It keeps entries by ref, by
  object (the `id` column, or `objectIdOf`) and by user, each list sorted by
  time. `valueChanges` reads the rows of an object's changes in one batch and
  keeps a change only where the column differs from the one before.

Measured with `IoMem`, 1000 inserts, 50 objects, 100 users
(`test/history/history-cost.spec.ts`, one run on a developer machine):

| What                                                            | Cost                       |
| --------------------------------------------------------------- | -------------------------- |
| Insert, without and with a user                                 | about 0.05 to 0.08 ms both |
| History row, without context / with user / with service context | 153 / 163 / 244 bytes      |
| Index build for 1000 changes                                    | 5 ms                       |
| `whoWrote`, `creatorOf`                                         | about 0.1 µs               |
| `participantsOf` (40 changes)                                   | about 0.4 µs               |
| `valueChanges` (40 changes)                                     | about 0.3 ms               |
| The same participants by scanning the history                   | about 8 ms                 |

## Route Resolution

Routes define paths through related data. The route system supports:

### Route Syntax

```text
/tableName                          # Root table
/tableName@hash                     # Specific row by hash
/tableName@timeId                   # Historic version
/tableName/childTable               # Relationship traversal
/tableName@hash/childTable@hash2    # Nested navigation
```

### Route Segments

```typescript
type RouteSegment = {
  tableKey: string; // Table name
  ref?: string; // Hash or timeId
  propertyKey?: string; // For tree navigation
  sliceIds?: SliceId[]; // Dimension filters
};
```

### Route Resolution Process

1. **Parse**: Split flat route string into segments
2. **Validate**: Check table existence and relationships
3. **Resolve References**:
   - Look up hash references in insert history
   - Convert timeIds to current hashes
   - Handle default refs (latest version)
4. **Navigate**: Traverse from root to leaf segment

### Example Resolution

Route: `/users@hash123/projects`

```text
Segment 1: users@hash123
├─ Table: users
├─ Ref: hash123
└─ Query: { _hash: 'hash123' }

Segment 2: projects
├─ Table: projects
├─ Parent: users (hash123)
└─ Query: WHERE projects references hash123
```

## Caching Strategy

The database uses several complementary caches, all exploiting the
content-addressed immutability of RLJSON data:

### 1. Query cache (`Db._cache`)

Cache keys are plain deterministic strings (route + serialized
where/filter/sliceIds/options) — an order of magnitude cheaper than the
former SHA-hash-of-deep-clone keys.

```typescript
const cacheKey =
  route.flat +
  '|' +
  JSON.stringify(where) +
  '|' +
  JSON.stringify(filter) +
  '|' +
  sliceIds.join(',') +
  '|' +
  routeAccumulator.flat +
  '|' +
  optionBits;
```

Caching is enabled when the route contains hash references (`@hash`) or
filters are applied; plain unfiltered queries are never cached.

**Invalidation:**

- Automatic: cache entries are indexed by the tables of their route and
  dropped when those tables receive data via `Db.insert`/`Db.insertTrees`
- Manual: `db.setCache(new Map())`
- Size-based: bounded LRU (500 entries, hit refreshes recency)

### 2. Content-addressed row cache (`Core.readRow`)

Rows are immutable and identified by content hash, so a successful
`(table, hash)` read is cached forever (bounded FIFO, 10 000 entries).
Concurrent reads of the same row are coalesced into one Io request.
Misses are not cached — a row may appear after a later insert.

### 3. Configuration caches (`Core`)

`rawTableCfgs` (invalidated on table creation/extension), positive
`hasTable` results and per-table content types are cached — they are
immutable or only grow.

### 4. Controller cache (`Db.getController`)

Initialized ref-less controllers are reused per table and invalidated
via a configuration version counter. Controllers memoize resolved base
layers and sliceIds by content hash.

### 5. Incremental DAG tips (`Db.detectDagBranch`)

InsertHistory tips are computed with one scan on first access and then
maintained in O(|previous|) per insert — conflict detection no longer
dumps the history per written row.

## Tree Processing

### Tree Structure

```typescript
type Tree = {
  id: string; // Node identifier
  children: string[]; // Hash references to child nodes
  meta: Json; // Node data
  isParent: boolean; // Has children flag
  _hash: string; // Content hash
};
```

### Tree Expansion Algorithm

**Problem**: Trees use content-addressed children (hash references). Naively expanding all children causes:

- Infinite recursion on circular refs
- Heap exhaustion on large trees
- O(n²) complexity on deep trees

**Solution**: Conditional expansion based on query context

### Tree INSERT and Root Node Creation

**Problem**: The `treeFromObject` function (from `@rljson/rljson`) automatically creates an explicit root node with `id='root'`. During INSERT operations, if the tree object already represents an isolated subtree (e.g., from `isolate()`), this creates a double-root structure:

- Auto-root (id='root') → User-root (id='root') → actual data nodes

This causes navigation issues because `TreeController` stops at the first node matching `id='root'`.

**Solution**: The `treeFromObject` call in `db.ts` (line 1365) uses a `skipRootCreation` parameter:

```typescript
const trees = treeFromObject(treeObject, true); // true = skip automatic root creation
```

This prevents the extra root wrapper when inserting tree data, allowing the subtree to be inserted with its existing structure intact.

```typescript
async get(where, filter?, path?): Promise<Rljson> {
  // Fetch matching tree nodes
  const trees = await this._core.readRows({...});

  // Single node check
  if (trees.length === 1) {
    const tree = trees[0];

    // KEY DECISION: Expand children only if navigating
    const shouldExpandChildren = path !== undefined;

    if (!shouldExpandChildren) {
      // WHERE clause query - return only this node
      return { [tableKey]: { _data: [tree], _type: 'trees' } };
    }

    // Route navigation - expand children
    const children = [];
    for (const childHash of tree.children ?? []) {
      const child = await this.get(
        childHash,
        undefined,
        treeRoute.deeper().flat  // Pass path to trigger expansion
      );
      children.push(...child[tableKey]._data);
    }

    return { [tableKey]: { _data: [...children, tree], _type: 'trees' } };
  }

  // Multiple nodes or no nodes
  return { [tableKey]: { _data: trees, _type: 'trees' } };
}
```

### Bulk Tree Insert (`Db.insertTrees` / `TreeController.insertMany`)

**Problem**: A file-sync catalog decomposes into one `Tree` node per file/
directory. For a catalog of ~184,000 files, `Db.insertTrees` used to call
`TreeController.insert()` once per node:

```typescript
const writePromises = trees.map((tree) =>
  controller.insert('add', tree, 'db.insertTrees'),
);
const writeResults = await Promise.all(writePromises);
```

Each `insert()` call wraps a single node in its own `Rljson` table payload
and calls `core.import()` on it — one dedup pass and one sort per node.
For 184k nodes that is 184k dedup+sort passes instead of one.

**Solution**: `TreeController.insertMany(values, origin)` assembles every
node into a single `Rljson` table payload (`{ [tableKey]: { _data: values } }`)
and calls `core.import()` exactly once — one dedup pass, one sort, for the
whole tree:

```typescript
async insertMany(values: Tree[], origin?: Ref) {
  const rlJson = { [this._tableKey]: { _data: values } } as Rljson;
  await this._core.import(rlJson); // single dedup + sort for all nodes

  // Root is the last node (post-order convention shared with insert()
  // callers such as treeFromObject / Db.insertTrees).
  const rootValue = values[values.length - 1];
  return [{
    [this._tableKey + 'Ref']: hsh(rootValue as Json)._hash as string,
    route: '',
    origin,
    timeId: timeId(),
  }];
}
```

`Db.insertTrees` now calls `controller.insertMany(trees, 'db.insertTrees')`
exactly once instead of mapping `controller.insert()` over every node. The
observable result is unchanged: the same rows are written (import is
content-addressed, so dedup is order-independent) and exactly one
`InsertHistoryRow` is written/returned for the root node — only the
per-node write mechanics were batched.

The second `trees.map(...)` call site in `Db._insert` (the generic,
route-driven recursive insert behind the public `Db.insert(route, tree)`
API) was **not** batched. That path processes an arbitrary nested Rljson
document that may mix cakes, layers, components and trees through a
uniform `runFns: Record<tableKey, ControllerRunFn>` abstraction — it only
has a bound `controller.insert` function per table, not the concrete
`TreeController` instance, so it cannot reach `insertMany` without
widening that generic abstraction for every controller type. It is also
not the identified bottleneck: large file-sync catalogs are ingested via
`Db.insertTrees`, not via a nested-document `Db.insert` call.

### Tree Memoization

The `buildTreeFromTrees` method uses memoization to avoid reprocessing nodes:

```typescript
async buildTreeFromTrees(trees: Tree[]): Promise<Json> {
  const memo = new Map<string, Json>();

  const buildNode = async (hash: string): Promise<Json> => {
    if (memo.has(hash)) return memo.get(hash)!;

    const tree = trees.find(t => t._hash === hash);
    if (!tree) throw new Error(`Tree node ${hash} not found`);

    const node = { ...tree.meta };

    if (tree.children && tree.children.length > 0) {
      for (const childHash of tree.children) {
        const childTree = trees.find(t => t._hash === childHash);
        if (childTree) {
          node[childTree.id] = await buildNode(childHash);
        }
      }
    }

    memo.set(hash, node);
    return node;
  };

  // Build from root (last element)
  return buildNode(trees[trees.length - 1]._hash);
}
```

### Safety Mechanisms

`TreeController.buildTreeFromTrees` guards against pathological input with
three limits:

1. **Node count cap**: `trees.length` must be ≤ 10,000,000 (raised from
   100,000 — the old cap threw outright on a ~184,000-node file-sync
   catalog).
2. **Iteration cap** (`MAX_ITERATIONS`): 20,000,000 recursive
   `buildObject` calls (raised from 1,000,000, proportional to the node
   cap) — guards against cycles/bugs producing runaway recursion.
3. **Depth cap**: 10,000 levels (unchanged) — a wide catalog tree (many
   siblings, shallow depth) does not need a higher depth limit; only the
   width-related caps above were raised.

Beyond `buildTreeFromTrees`:

4. **Path-based Expansion**: Only expand children when navigating
5. **Memoization**: Prevent redundant processing
6. **Early Returns**: Short-circuit on leaf nodes

## Missing Rows

`MissingRows` (`src/missing-rows.ts`) walks a store breadth first from the row
a ref names, one `readRowsByHashes` per table and level (row by row on an Io
without it), straight on the Io: no `Core` cache, so a row the store lost is
missing again. What a row references comes from its content type (trees,
edit chains, layers, cakes, slice ids, insert history) and from the declared
`ColumnCfg.ref` columns of its table's newest config. The insert history's
declared reference points to a multi edits table, but its value names a row
of the table the history belongs to, so that one type is special-cased. A walk
that finds nothing missing adds every visited hash to a set of complete
subtrees; one that finds rows missing remembers nothing.

## Rows Between Two Refs

`RowsBetween` (`src/rows-between.ts`) and `MissingRows` share the walk in
`src/row-walk.ts`: locating a ref, reading rows by hash straight from the Io,
and the references of a row by content type and `ColumnCfg.ref`. It walks
`previous` completely into a set of hashes, then walks `next` breadth first
with that set as already visited. Walking `previous` costs one read per table
and level; the set holds one hash per row under it.

## Derive

`Derivation` (`src/derive.ts`) reads straight from one Io, like `MissingRows`,
and resolves chains itself with `mergeSliceIds` and `mergeLayer` of
`@rljson/rljson`. It is not built on `Join`: the join reads one cake and
applies edits, it does not compare two. Each pair `(type, table, previous,
next)` is derived once; the promise is memorised, so the same pair reached
twice, e.g. a slice ids row shared by the layers of a cake, gives the same
derived row. Created rows are hashed with `hip` and kept by table; `_row` reads
them before the store, so derived rows can be derived further in the same run.
Entries of a list of references are paired by slice id first: the slice id is
the identity of a row in Rljson, revision rows are optional. An entry like
`{ ref, sliceIds }` names its slice ids itself and is paired by them first. The layers whose
`componentsTable` is the table of the entries name the slice ids; an entry
paired by neither slice id nor revision row is taken over whole.
`deriveSliceIds`, `deriveLayer`, `deriveCake` and `deriveComponent` each run a
new `Derivation` and return its ref and rows.

## Join System

The Join system provides SQL-like operations on query results.

**Location**: `src/join/join.ts`

### Join Operations

```typescript
class Join {
  // Selection (columns)
  select(columnSelection: ColumnSelection): void;

  // Filtering (rows)
  filter(rowFilter: RowFilter): void;

  // Sorting
  sort(rowSort: RowSort): void;

  // Value mutation
  setValue(setValue: SetValue): void;

  // Whole-component replacement (see "Put Component" below)
  putComponent(data: PutComponent): void;

  // Result access
  async rows(): Promise<JoinRows>;
  async columns(): Promise<JoinColumn[]>;
}
```

### Join Processing Pipeline

```text
Container (rljson, tree, cell)
    ↓
Initialize Join
    ↓
┌─────────────┐
│  Selection  │ → Filter columns
└──────┬──────┘
       ↓
┌─────────────┐
│   Filter    │ → Filter rows
└──────┬──────┘
       ↓
┌─────────────┐
│    Sort     │ → Order rows
└──────┬──────┘
       ↓
┌─────────────┐
│  SetValue   │ → Modify values
└──────┬──────┘
       ↓
Result (JoinRows)
```

### Column Selection

```typescript
class ColumnSelection {
  constructor(
    route: Route,
    columns: ColumnInfo[],
    selectionType: 'include' | 'exclude' = 'include',
  );

  process(rows: JoinRows): JoinRows;
}
```

### Row Filtering

```typescript
class RowFilter {
  constructor(route: Route, filters: Record<string, FilterProcessor>);

  process(rows: JoinRows): JoinRows;
}
```

Supported filter types:

- String filters (equals, contains, startsWith, endsWith, regex)
- Number filters (equals, gt, gte, lt, lte, range)
- Boolean filters (equals, notEquals)
- Column filters (compare columns)

## Multi-Edit System

The MultiEditManager provides transactional editing capabilities.

**Location**: `src/edit/multi-edit-manager.ts`

### Architecture

```text
MultiEditManager
├─ Tracks head MultiEditProcessor
├─ Registers as Db notify callback
├─ Manages edit history
└─ Publishes completed edits

MultiEditProcessor
├─ Executes individual EditActions
├─ Maintains intermediate state
├─ Builds result Join
└─ Supports rollback
```

### Edit Chain

`EditChainManager` (`src/edit/edit-chain-manager.ts`) is the content-agnostic
sibling of `MultiEditManager`: it writes the same three rows per entry
(`Edits`, `MultiEdits`, `EditHistory`) but accepts any number of `previous`
entries, applies nothing and holds no head. `entries()` reads a batch of
entries with one `Core.readRowsByHashes` call per table. A caller that passes
`timeId` makes an entry a function of its content, so two nodes appending the
same entry write the same rows and get the same ref.

### Edit Actions

```typescript
type EditAction = {
  type: 'columnSelection' | 'rowFilter' | 'rowSort' | 'setValue' | 'putComponent';
  params: {...};
};
```

### Put Component (whole-document upsert)

`putComponent` is a document-native EditAction: instead of describing a
change as a column selection + a value, it carries the **whole**
content-addressed component object and where it goes:

```typescript
interface PutComponent {
  layer: TableKey; // the layer (collection) to write into
  sliceId: SliceId; // the slice (document id) to set
  component: Json; // the whole component object, e.g. {_hash, ...fields}
}
```

This lets one edit express a whole-document upsert (e.g. a Mongo
document write) instead of one edit per changed field.

Applying it appends the component to the layer's `add` map, i.e.
**`Layer.add[sliceId] = <ref of component>`**, append-only:

- The new layer row's `base` is set to the layer's _current_ ref, so the
  write chains onto the existing layer history (see
  `LayerController.resolveBaseLayer`) instead of rewriting it. Every
  slice already reachable through that history — both the layer's own
  prior `add` entries and anything inherited through its own `base` —
  keeps resolving exactly as before.
- Only the one changed slice is touched. Unlike `setValue` (which joins
  and re-emits every slice of the selected columns), `putComponent`
  never reads or rewrites any other slice, so the cost does not grow
  with the size of the layer.
- The component is content-addressed like any other row: re-applying
  the same `PutComponent` twice yields the same ref, so publishing is
  idempotent.

**SliceId maintenance (new documents are fully readable).** Slice
membership is resolved _separately_ from `add`, from the sliceIds base
chain — and by two different anchors: a layer-level sliceId-filtered
`db.get` resolves it from the layer's `sliceIdsTableRow`, while
`db.join` (the engine `MultiEditProcessor.applyEditHistory` rebuilds
joins with) resolves it from the _cake's_ `sliceIdsRow`. So writing only
`add[sliceId]` would leave a brand-new document invisible to those
readers. `putComponent` therefore also extends the slice set: it emits a
new `SliceIds` row `{ base: <current tip>, add: [sliceId] }` and points
**both** the new layer's `sliceIdsTableRow` and the new cake's
`sliceIdsRow` at it (when they share a tip — the usual case — the two
rows are identical and de-duplicate to one). The append is
unconditional; the slice-id resolver de-duplicates, so re-putting an
existing document stays correct (it just adds a redundant, GC-able chain
link). With this, a newly inserted document is fully readable after
publish via **both** a `db.get([sliceId])` filter and the sliceId-driven
`db.join` reconstruction path.

`Db.insert()` needs no changes for this: `putComponent` produces a
regular cake tree whose target layer's `add` map has one entry shaped
as a nested component tree — exactly the shape the existing `layers`
branch of `Db._insert` already resolves (write the component, take its
ref, rebuild `add[sliceId] = ref`). The one thing that route does _not_
write is the sliceIds table, so `Join.putComponent` surfaces the new
`SliceIds` row(s) via `pendingSliceIdsInsert` and `MultiEditProcessor`
persists them (via `core.import`, content-addressed and idempotent)
when it applies the edit.

Because a single whole-component replacement does not fit the
column-oriented `Join.insert()` model (one `{route, tree}` per
selected column), `Join.putComponent()` bypasses it: it records the
resulting `{route, tree}` directly on the Join, and `Join.insert()`
returns that single pre-built insert instead of merging column inserts
when present.

Deleting/removing a slice from a layer (a tombstone) is intentionally
out of scope for `putComponent` — a separate future EditAction.

### Transaction Flow

```text
1. Create MultiEditManager
   ↓
2. Start multiEdit()
   ├─ Get or create head processor
   ├─ Execute edit callback
   └─ Return updated head
   ↓
3. Apply EditActions
   head.edit(action1)
   head.edit(action2)
   ↓
4. Publish Head
   manager.publishHead()
   ├─ Get result Join
   ├─ Insert into Db
   └─ Notify observers
```

## Design Decisions

### 1. Content-Addressed Immutability

**Decision**: All data is immutable and identified by content hash.

**Rationale**:

- Eliminates update conflicts
- Enables perfect caching
- Supports version history naturally
- Allows secure data sharing

**Trade-offs**:

- Higher storage requirements
- More complex mutation patterns
- Requires hash computation overhead

### 2. Controller Abstraction

**Decision**: Each table type has a specialized controller.

**Rationale**:

- Encapsulates type-specific logic
- Enables polymorphic operations
- Simplifies testing and maintenance
- Supports future table types

**Trade-offs**:

- More complex class hierarchy
- Requires careful interface design

### 3. Recursive Route Resolution

**Decision**: Routes are resolved recursively, segment by segment.

**Rationale**:

- Handles arbitrary nesting depth
- Natural fit for hierarchical data
- Enables lazy loading
- Supports circular references

**Trade-offs**:

- Risk of stack overflow (mitigated by depth limit)
- Complex debugging
- Performance overhead

### 4. Path-Based Tree Expansion

**Decision**: TreeController uses `path` parameter to control expansion.

**Rationale**:

- Prevents heap crashes on large trees
- Preserves navigation functionality
- Simple, clear semantics
- Minimal API changes

**Trade-offs**:

- Subtle behavior difference between query types
- Requires understanding of path parameter
- Documentation burden

### 5. Caching by Query Signature

**Decision**: Cache results by hash of route+where+filter+options.

**Rationale**:

- Optimal cache hit rate
- Automatic cache key generation
- No manual cache management
- Supports complex queries

**Trade-offs**:

- Memory growth on diverse queries
- No automatic invalidation
- Hash computation overhead

### 6. Join System Design

**Decision**: Separate Join class for data transformation.

**Rationale**:

- Separation of concerns
- Composable operations
- Testable in isolation
- Reusable across contexts

**Trade-offs**:

- Additional abstraction layer
- More object creation
- Steeper learning curve

## Performance Considerations

### Query Optimization

1. **Batch SliceId Resolution**: Resolve all sliceIds in parallel
2. **Controller Memoization**: Cache controller instances
3. **Result Caching**: Cache query results by signature
4. **Lazy Loading**: Only fetch data as needed
5. **Parallel Fetches**: Fetch independent data concurrently

### Memory Management

1. **Streaming**: Use streaming for large data exports
2. **Pagination**: Support paginated queries (future)
3. **Cache Eviction**: Implement LRU cache policy (future)
4. **Weak References**: Use WeakMap for temporary data (future)

### Recursion Safety

1. **Depth Limiting**: Max 100 recursion levels
2. **Path Checking**: Detect navigation context
3. **Memoization**: Avoid redundant processing
4. **Early Exits**: Short-circuit when possible

## Testing Strategy

### Unit Tests

- Controller operations (get, insert, table)
- Route parsing and validation
- Filter processing
- Cache behavior

### Integration Tests

- Full query flows (db.get)
- Insert operations (db.insert)
- Version history
- Multi-edit transactions

### Performance Tests

- Large tree queries
- Deep recursion
- Cache hit rates
- Memory usage

### Critical Test Cases

```typescript
describe('Tree WHERE clause fix', () => {
  it('should return ONLY ONE NODE when querying by _hash');
  it('should prevent heap crash with large trees');
  it('should expand children when path is provided');
});
```

## Connector (Sync Protocol)

The `Connector` class implements the client side of the RLJSON sync protocol. It sits between a local `Db` and a socket, enriching outgoing refs with protocol metadata and processing incoming refs with safety guarantees.

### Responsibilities

```text
┌────────────────────────────────────────────────┐
│                  Connector                     │
│                                                │
│  Outgoing path (Db → socket):                  │
│    1. Db.notify fires with InsertHistoryRow    │
│    2. Auto-populate predecessors from          │
│       InsertHistoryRow.previous                │
│    3. Enrich with seq, c, t, p (per config)    │
│    4. Add to sent-refs dedup set               │
│    5. Emit ConnectorPayload on socket          │
│                                                │
│  Incoming path (socket → callbacks):           │
│    1. Receive ConnectorPayload from socket      │
│    2. Reject self-echo (origin === own origin)  │
│    3. Reject duplicate (ref already received)   │
│    4. Detect sequence gaps                      │
│    5. Invoke listen() callbacks                │
│    6. Emit client ACK (if requireAck)           │
│    7. Request gap-fill (last, see below)        │
└────────────────────────────────────────────────┘
```

### Bounded dedup strategy

The Connector tracks recently sent and received refs to prevent duplicates. Both sets use **two-generation eviction**:

1. A `current` Set accumulates refs.
2. When `current.size ≥ maxDedupSetSize`, it rotates: `previous = current`, `current = new Set()`.
3. Lookups check **both** `current` and `previous`.
4. This caps memory at ≈ 2 × `maxDedupSetSize` entries (default 10 000 per generation).

The eviction is O(1) — no per-entry bookkeeping — and avoids the overhead of a full LRU cache.

### Auto-predecessor from InsertHistory

When `causalOrdering` is enabled, the Connector's Db observer reads the `previous` field from each `InsertHistoryRow` emitted by `Db.notify`. These `InsertHistoryTimeId` values become the `p` (predecessors) array in the outgoing `ConnectorPayload`. This eliminates the need for manual `setPredecessors()` calls in normal database-driven workflows.

### listen()

`listen()` registers callbacks that receive incoming refs through the full sync pipeline: origin filtering, dedup, gap detection, and ACK. All protocol safeguards are applied before callbacks are invoked.

### Gap-fill ordering

A gap is detected when a sender's `seq` jumps. Two rules keep the answer from
feeding back into the question:

- **The request goes out last.** `_processIncoming()` first moves the sender's
  high-water mark, records the ref and notifies callbacks, and only then emits
  `gapFillReq`. A synchronous transport (in-memory sockets in tests) answers
  inside `emit`, and when the missing message never reached the hub the
  answer carries the very ref that revealed the gap. Asked earlier, that ref
  reopened the same gap and recursed until `Maximum call stack size exceeded`
  (seen in `@rljson/fs-agent`'s `heals-after-forced-divergence`, which drops a
  push on purpose), or was delivered twice.
- **Own refs are skipped.** The hub answers from its whole ref log, every
  sender included. A gap-fill entry carrying this connector's own origin is
  dropped, as the live channel drops it.

A `seq` lost before the hub stays missing — the hub cannot replay what it never
received. Closing that divergence is the anti-entropy's job
(`@rljson/fs-agent`), not the gap-fill's.

### sendWithAck ordering

The `sendWithAck()` method registers the ACK listener **before** emitting the ref on the socket. This prevents a race condition with synchronous transports (e.g., in-memory sockets used in tests) where the ACK fires during `send()` and would be lost if the listener were registered after.

### Bootstrap handler

The Connector registers a listener on `events.bootstrap` in `_init()` via `_registerBootstrapHandler()`. When the server sends a bootstrap message (latest ref on connect, or periodic heartbeat), the handler feeds the `ConnectorPayload` directly into `_processIncoming()`. This means:

- **Dedup**: Refs already received via multicast are filtered out automatically
- **Gap detection**: If `causalOrdering` is enabled, bootstrap refs participate in sequence tracking
- **Callbacks**: `listen()` callbacks fire for genuinely new refs
- **ACK**: If `requireAck` is enabled, client ACKs are sent back

The `tearDown()` method cleans up the bootstrap listener alongside all other socket listeners.

### Stamp handling

A stamping server (`@rljson/server`) puts a `RefStamp` on the payloads it relays. The Connector never mints or orders stamps; it only carries them, and it checks every one with `isRefStamp` before passing it on:

- **Incoming**: `_processIncoming()` copies a well-formed `payload.stamp` into the `RefArrivalInfo` handed to `listen()` callbacks — for multicast and bootstrap alike, since both take that path. A malformed one is left out.
- **Outgoing**: `send(ref, { stamp })` sets `payload.stamp` only for a well-formed stamp, so a ref forwarded or announced again keeps the stamp it already has.
- **The sender's own stamp**: the server relays a ref to everyone but its sender, and tells the sender on `events.stamp` (`${route}:stamp`, a `StampPayload`). `_registerStampHandler()` listens in `_init()` and calls the `onStamp()` callbacks; a notice without a string ref or a well-formed stamp is dropped. `tearDown()` removes the listener.

### Conflict Detection

The `Db` class integrates DAG branch conflict detection directly into the write path. After every call to `_writeInsertHistory()`, the system invokes `detectDagBranch(table)` to scan the InsertHistory for forks.

**Algorithm (`detectDagBranch`)**:

1. Load all rows from `{table}InsertHistory`.
2. Build a set of all timeIds that appear as someone's `previous`.
3. Tips = rows whose `timeId` is **not** in that set (no descendant).
4. If more than one tip exists → DAG branch conflict.

```text
       ┌─── tip A  (17000…:AbCd)
root ──┤
       └─── tip B  (17000…:EfGh)
       ↑
   DAG branch: two concurrent writes, no merge yet
```

**Observer pipeline:**

```text
_writeInsertHistory()
  └──► detectDagBranch(table)
         └──► if conflict found:
                _notifyConflict(table, conflict)
                  └──► fire all callbacks in _conflictCallbacks[route]
```

**Connector integration**: `Connector.onConflict(callback)` calls `db.registerConflictObserver()` under the hood, so callbacks fire for conflicts on the route managed by that Connector. `tearDown()` calls `db.unregisterAllConflictObservers()` to clean up.

**Key properties:**

| Property          | Value                                                                        |
| ----------------- | ---------------------------------------------------------------------------- |
| Detection trigger | Every `_writeInsertHistory()` call                                           |
| Scope             | Per-table (each table's InsertHistory is independent)                        |
| Resolution        | Not provided — detection and signaling only                                  |
| Merge detection   | A conflict **disappears** when a merge row references all tips as `previous` |

## Future Enhancements

### Planned Features

1. **Query Optimization**
   - Query planner
   - Index support
   - Parallel execution

2. **Advanced Caching**
   - LRU eviction
   - Cache warming
   - Distributed caching

3. **Pagination**
   - Cursor-based pagination
   - Offset-limit pagination
   - Stream processing

4. **Transactions**
   - ACID guarantees
   - Rollback support
   - Conflict resolution

5. **Replication**
   - Master-slave replication
   - Multi-master replication
   - Conflict-free replicated data types (CRDTs)

## Debugging Tips

### Enable Query Logging

```typescript
// Add to Db._get for debugging
console.log('Route:', route.flat);
console.log('Where:', JSON.stringify(where));
console.log('Depth:', depth);
```

### Trace Tree Expansion

```typescript
// Add to TreeController.get
console.log(`Tree expansion: ${tree.id}, path=${path}`);
console.log(`Should expand: ${path !== undefined}`);
```

### Cache Analysis

```typescript
console.log('Cache size:', db.cache.size);
console.log('Cache keys:', Array.from(db.cache.keys()));
```

### Route Inspection

```typescript
console.log('Route segments:', route.segments);
console.log('Property key:', route.propertyKey);
console.log('Is valid:', route.isValid);
```

## Contributing

When contributing to @rljson/db:

1. **Understand the layers**: Know which layer owns which responsibility
2. **Preserve immutability**: Never modify data in place
3. **Test tree operations**: Always test with large/deep trees
4. **Document behavior**: Explain non-obvious design choices
5. **Benchmark changes**: Profile performance-critical paths
6. **Update tests**: Add tests for new features and bug fixes

## References

- [RLJSON Specification](https://github.com/rljson/rljson)
- [Content-Addressed Storage](https://en.wikipedia.org/wiki/Content-addressable_storage)
- [Merkle Trees](https://en.wikipedia.org/wiki/Merkle_tree)
- [Immutable Data Structures](https://en.wikipedia.org/wiki/Persistent_data_structure)
