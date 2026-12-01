<!--
@license
Copyright (c) rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# The history tells who changed what when

## Motivation

- A `Db` recorded what was inserted and edited when, but not who did it.
  Questions like "who created this", "who worked on it" or "who changed
  this price when" had no answer.
- The answer must not touch the data: equal data keeps its hash, whoever
  writes it.
- Reading the whole history for every such question gets slow as the
  history grows.

## Strategy

- Write the history context of `@rljson/rljson` into every insert and
  edit history row the `Db` writes
- Take it from the `Db`, or per call, since one `Db` may serve several
  users
- Carry it through the `Connector`, so every node names the same author
- Map long user IDs to short ones in a users table
- Build an index from the insert history and keep it current through the
  event model
- Measure what it costs

## Writing the context

- `new Db(io, { context })`: the context of the `Db`, already passed to
  every hook, now also goes into every history row
- `insert(route, tree, { context })`, `insertTrees(key, trees,
  { context })` and `EditChainManager.append({ context })` take a context
  of their own; `DbInsertOptions` names the options of `insert`
- `db.historyContext()` resolves the context; `_insert` puts it on the
  rows of every level before the observers run
- Stored as the columns `user` and `context`; edit history entries get the
  context of the `Db` when they carry none

## Carrying it through sync

- The `Connector` sends the context of an insert as `ctx`
- A received, valid `ctx` reaches the listeners as
  `RefArrivalInfo.context`; a receiver passes it on to its own insert

## Short user IDs

- `UserIds` keeps a users table: `assign(id, displayName?)` gives a new
  user the highest short ID plus one, keeps the short ID of a known one
- Calls run one after the other, so two never take the same short ID
- `load()` refuses a table where two users share a short ID or a user has
  two; of several rows of a user, the newest by insert history wins

## The history index

- `HistoryIndex` reads the insert history of the tables given to `add()`
  once and follows `afterInsert` from then on; `flush()` waits for it
- Entries are kept by ref, by object (the `id` column or `objectIdOf`)
  and by user, each sorted by time
- `whoWrote`, `changesOf`, `creatorOf`, `participantsOf`, `changesBy`;
  `valueChanges(table, id, column)` reads the versions in one batch and
  keeps the changes where the column differs

## Cost

- 1000 inserts, 50 objects, 100 users, in memory: an insert takes about
  0.05 to 0.08 ms with or without a user
- A history row grows from 153 to 163 bytes with a user, 244 with a
  service context
- The index builds in 5 ms; `whoWrote` and `creatorOf` take about 0.1 µs,
  `participantsOf` 0.4 µs, `valueChanges` 0.3 ms; a scan of the history
  for the same participants takes about 8 ms

## Dependency updates

- `@rljson/rljson`: `HistoryContext`, the columns `user` and `context` of
  insert and edit history, `ShortUserId`, the users table config and
  `ConnectorPayload.ctx`

## Open Points

- Before-write hooks see the context of the `Db` or of `ioFor`, not the
  context passed to one insert
- The index covers the insert history; edit history entries carry the
  context but are not indexed yet
