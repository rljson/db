# Changelog

## [Unreleased]

### One form for `add` and `remove`

- `LayerController.insert` and `SliceIdController.insert` write no empty
  `remove`; it would give the same content another hash.
- An insert that changes nothing against its base returns the ref of the base
  and writes no row. For a layer, its slice ids row must be that of the base.
- `Core.import` refuses rows with an empty `remove`, also when the data points
  to rows it does not contain. Rows that are stored already can still be
  read, and can serve as predecessors.

### Slice ids that start with `_`

- Deriving, `MissingRows`, `rowsBetween` and the pairing of list entries
  keep slice ids that start with `_`. Only the key `_hash` of a layer's
  `add` is skipped. Before, such a slice id lost its component: a cake
  with one could not be derived, and its components were not walked.

### Rows between two refs

- **`rowsBetween(io, next, previous)`** and **`RowsBetween`** return the rows
  under `next` that are not under `previous`, by table. The walk stops at
  every row `previous` has. A ref in no table, or a row the store lacks under
  `next`, throws.
- `MissingRows` and `RowsBetween` share one walk (`src/row-walk.ts`);
  `MissingRows` behaves as before.

### Derive rows against their predecessors

- **`deriveSliceIds`, `deriveLayer`, `deriveCake`, `deriveComponent`**
  write a row against its predecessor, so it stores only the difference,
  and return its ref and the rows created. The derived rows resolve to the
  same data as the new row.
- **`deriveComponent`** takes rows of any table: it derives cakes, layers
  and slice ids, follows the reference columns of components, calls itself
  for changed children and pairs the entries of reference lists by the slice
  ids an entry names itself (`{ ref, sliceIds }`), by the slice id a layer
  assigns them, or else through the `predecessor` of revision rows.
  Unchanged children are taken over.
- **`deriveCake`** checks that each layer on the slice ids row of the cake
  assigns exactly its slice ids.
- **`Derivation`** runs several derivations and derives each pair once.

### `resolveBaseLayer` follows both base chains

- **Removed slice ids are dropped.** `LayerController.resolveBaseLayer` read
  `SliceIds.remove`, a list, as a record, so it kept every slice id a slice
  ids row removed.
- **The slice ids row of a layer is resolved along its own `base` chain.**
  Before, a layer only got the `add` of its slice ids row, without the
  slice ids of that row's bases.
- The slice ids of a layer are now those of its own slice ids row, resolved;
  the assignments are merged with `mergeLayer` of `@rljson/rljson`. Tests
  build and resolve chains of layers and slice ids rows.
### Tests before the build, not inside it

- `pnpm run build` runs the tests through `prebuild` instead of starting
  with `pnpm test`. `gg do publish` runs the tests itself, only where the
  checks have not passed for the released state, builds with
  `--config.enable-pre-post-scripts=false` and uploads with
  `--ignore-scripts`, so a release no longer runs the whole test suite a
  second time after the merge.
- `prepublishOnly` only builds: the build's `prebuild` runs the tests,
  a second `pnpm run test` after it ran them twice.

### Built on the newest `@rljson` packages

- `@rljson/validate` is the newest
  releases, all on `@rljson/rljson` 0.0.92, so an application that uses
  this package gets one copy of each.
- `pnpm run lint` type-checks first (`tsc --noEmit`): a type error fails
  the lint, and with it the commit check.

### Who caused a change: history context, short user IDs, history index

- **`Db` writes a history context.** The `context` of a `Db`, or the
  `context` option of `insert`, `insertTrees` and `EditChainManager.append`,
  goes into every insert and edit history row: the user in the column
  `user`, the other keys in `context`. The data rows and their hashes stay
  untouched. `db.historyContext()` resolves it; `DbInsertOptions` names the
  options of `insert`.
- **`Connector` carries the context.** It sends the context of an insert as
  `ctx` and hands a valid received one to its listeners as
  `RefArrivalInfo.context`.
- **`UserIds`**: maps long user IDs to short ones in a users table, assigns
  the next free short ID, never gives one twice and refuses a table where two
  users share one.
- **`HistoryIndex`**: answers `whoWrote`, `changesOf`, `creatorOf`,
  `participantsOf`, `changesBy` and `valueChanges` from the insert history,
  follows later inserts through the event model.

### One event model for hooks, observers and notifiers

- **`DbEvents`: hooks before every read and write.** A hook lets the
  operation pass, refuses it (`DbHookRefusedError`) or filters its rows.
  Hooks run by priority, then in registration order; `tables` limits a hook
  to some tables.
- **Observers after writes and inserts.** `afterWrite` and `afterInsert`
  start in the same order, are not awaited and only report their errors.
- **`Notify` runs on the event model** with an unchanged API:
  `registerObserver`, `unregisterObserver` and `db.notify` behave as before.
- **Loop protection.** Hooks read and write through `event.io`; hooks that
  trigger each other deeper than `maxDepth` (default 8) end with a
  `DbHookLoopError`.
- **`new Db(io, { events, context })`, `db.events`, `db.ioFor(context)`.**
  The context names who reads or writes; `ioFor` serves the same store with
  another context. `EventIo` wraps any `Io`.
- **`MockHook`** records what it sees and refuses or filters as configured.
- **Caches and read hooks.** While read hooks are registered, the query
  cache of `Db` and the row caches of `Core` are bypassed, so every read
  passes the hooks. `Core` takes `{ bypassRowCache }`.
- `Notify`, `NotifyCallback` and `DbOptions` are exported.

### `MissingRows`: the rows under a ref a store lacks

- **New class `MissingRows`:** `of(ref, limit?)` lists the rows under a ref
  that one store lacks, `holds(ref)` says whether it lacks none. It reads only
  that store, finds the ref's row in any table — by the whole ref, or by the
  part after its last `:` — and follows every reference: declared reference
  columns, `previous` of edit chains, tree `children`, layers, cakes, slice
  ids and insert history. Blobs are not followed. Subtrees found complete are
  remembered by hash, so the next ref walks only its new rows.

### The build runs on Windows

- **`pnpm run build` copies with a node script:** the READMEs and
  `src/example.ts` go into `dist` through `scripts/copy-readme-to-dist.js`
  instead of `cp` and `mkdir`, which `cmd.exe` refuses. `dist` holds the same
  files as before.

## [0.1.5]

### The rljson DNA 0.4.0: docs language first, no prompts hook

- `@rljson/dna-rljson` 0.4.0, on dna-gg 2.0: the guides and templates of the
  DNA live in `doc/en/`, `doc/de/` and `doc/fa/`. The Claude Code hook that
  would keep every prompt in a project management repo is gone, with
  `.claude/hooks` and `.claude/settings.json`. New are the architecture guide
  and the `/gg-review-architecture` skill.
- The own documentation follows: `doc/<file>` to `doc/en/<file>`. The links
  point to the new places.

## [0.1.4]

### CLAUDE.md keeps this repo's own rules

- The rules every rljson repo shares (coverage, pinning, docs, releases,
  reviews) come with the rljson DNA: `doc/guides/rljson-guide.md` and
  `doc/guides/for-ai/rljson-review-guide.md`. `CLAUDE.md` no longer repeats
  them and no longer describes the old `gg one` workflow.

## [0.1.2]

### Developed in gg tickets

- **Developed in gg tickets.** The rljson DNA (`@rljson/dna-rljson`) is raised to gg's current workflow: the `/gg-*` skills, the development guide and the quick check.
- **Pull requests are checked by the quick check** (`gg one did commit`: every commit went through gg's local lint, tests and coverage). `Build and Test` runs on `main` after the merge.
- **Dependencies raised to their newest versions** (TypeScript 6 among them).

### Releases go through gg

**What changed for contributors.** A release happens only when the owner
runs `gg one do publish`, which merges first and uploads only what `main`
holds (`--merge-only` merges without a release); the CI publish was already
switched off. CLAUDE.md describes
the whole workflow through gg — `gg one do create ticket`, `gg one do
commit`, `gg one do push`, `gg one do publish`. The scripts gg replaces —
`create-branch.js`, `push-branch.js`, `wait-for-pr.js`, `publish-to-npm.js`,
`add-version-tag.js` — are removed.

**What was wrong.** The section that collected every release up to 0.0.47
was still headed `## [Unreleased]`, although everything in it shipped long
ago, and this entry adds a real `## [Unreleased]` above it. It is headed by
the releases it describes now.

## [0.1.1]

### The hub's order reaches the client

A stamping server (`@rljson/server` ≥ 0.0.76, `ServerOptions.stamp`) gives
every ref it relays a `RefStamp` — `(domain, epoch, hub, n)`, compared with
`compareRefStamp` and read from no clock. The Connector carries it without
interpreting it:

- **Added** `RefArrivalInfo.stamp`: a listener's third argument holds the stamp
  an announcement or a bootstrap arrived with.
- **Added** `send(ref, { stamp })`: a ref forwarded by a bridge, or announced
  again, keeps the stamp it already has instead of getting a second one.
- **Added** `onStamp(cb)`: a hub relays to everyone but the sender, so the
  sender is told its stamp on `${route}:stamp`. This is the only way it learns
  it.
- A malformed stamp, from the wire or from a caller, is dropped, never passed
  on. Against a server that does not stamp, nothing changes.
- **Exported** the types `RefArrivalInfo`, `StampCallback`, `RefStamp` and
  `StampPayload`.

### `EditChainManager`

**Added** an append-only edit chain that knows nothing about what its entries
contain. An entry names its data (`dataRef`), what it was made from
(`previous`: none for a root, two or more for a merge) and an action. It keeps
no head and orders nothing by `timeId`: where a caller stands is the caller's
state. `entries()` reads many entries in three batched reads and leaves out any
whose rows cannot all be read.

### Dependencies

`@rljson/rljson` 0.0.86, `@rljson/io` 0.0.85.

## [0.0.48]

### A gap-fill storm can no longer feed itself

A gap-fill answer is processed ref by ref through `_processIncoming`, so any ref
in it that jumps ANOTHER sender's sequence opens a second gap and asks again.
Each answer carries the hub's whole matching ref log, so each round trip is
expensive on the hub: on 2026-09-29 the cloud EventHub served **858 of them in
18.2 seconds** and died of `FATAL ERROR: Reached heap limit`, heap at 990 MB,
inside socket.io's outbound packet encoder — 124-203 kB of `JSON.stringify` per
answer, built synchronously, faster than the collector could keep up.

This is a different fault from the recursion closed in 0.0.47 (#60). That one was
one ref reopening its own gap until the call stack blew; this one is many senders'
refs opening each other's gaps, and it terminates — expensively.

- **Added** `Connector.gapFillMinIntervalMs` (250 ms) and a rate limit in front
  of the request.

### Why a rate limit and not a suppression

The tempting fix is to mark replayed refs the way a bootstrap is marked and skip
gap detection for them. **That loses refs.** A gap-fill answer is filtered by one
`afterSeq` across every sender in the log, so it routinely carries refs from
senders whose own gaps it does not fill. Skipping detection would move those
senders' high-water marks past refs that were never delivered, and nothing would
ever ask for them again.

So the rate is bounded instead of the detection. A storm collapses to a couple of
requests; every gap is still detected, and the next live ref re-opens any request
the window dropped. Nothing is permanently suppressed — the property that makes
this safe to put in the convergence path, and the reason the tests assert it
explicitly.

Pairs with `@rljson/server` 0.0.70, which bounds the size of each answer. Either
change alone survives the storm; together the storm costs a couple of 25 kB
messages instead of 858 × 150 kB.

## [0.0.47] and earlier — released before every version had a heading

### Added

- **`stateBeaconEvent(route)`** (ONE-446): the name of the event a hub's
  state beacon is sent on (`${route}:state`). Defined next to the Connector
  because the Connector deliberately never subscribes to it; imported by
  `@rljson/server` (which sends it) and `@rljson/fs-agent` (which reads it),
  so the name exists once instead of in both.

### Changed

- **`@rljson/io` pinned to 0.0.79.** Its two fixes — an error that survives the
  peer boundary so a benign miss stays benign, and a readable that rejects with
  nothing no longer breaking the read — reach every package that reads through
  `db`. Pinned here first because `db` declares `io` itself: lifting it only in
  a consumer would leave `db` running against an `io` it never declared.

### Fixed

- **Gap-fill no longer recurses on a message the hub never received**
  (ONE-446). The Connector asked for a gap before recording the ref that
  revealed it; over a synchronous socket the answer arrived inside that
  request, carried the same ref again and reopened the same gap — until
  `Maximum call stack size exceeded` swallowed the ref (1–16 times per CI run
  of `@rljson/fs-agent`). The request now goes out last, and gap-fill entries
  with the connector's own origin are skipped like on the live channel.

- **Tree INSERT Double-Root Issue**: Fixed bug where `treeFromObject` was creating an automatic root node wrapper even for already-isolated subtrees during INSERT operations. This caused a double-root structure (auto-root wrapping user-root, both with id='root') that prevented proper tree navigation. The fix adds a `skipRootCreation` parameter to `treeFromObject` call in `db.ts` line 1365, which is set to `true` to prevent the extra wrapper when inserting tree data.
  - Impact: Tree INSERT operations now work correctly without requiring `isolate()` calls
  - Tests: All 361 tests passing, including previously failing "insert on tree simple branch" and "insert new child on branch"

## [0.0.1]

Initial commit.
