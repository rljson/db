<!--
@license
Copyright (c) rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# One event model for hooks, observers and Notify

## Motivation

- Code that wants a say in what a `Db` reads and writes had no place to hang
  itself in. `Notify` only told callbacks after an insert, could not stop
  anything and saw neither plain reads nor writes.
- Rules about who may see or change which rows, automations that react to
  writes, and notifications all need the same thing: one ordered place in
  front of and behind every read and write.
- Several mechanisms side by side would disagree about order and would each
  miss part of the traffic. So `db` gets one event model, and `Notify`
  moves onto it.

## Strategy

- One class, `DbEvents`, holds every hook and observer of a `Db`.
- Before hooks run before a read or write and decide: pass, refuse or
  filter rows. Observers run after a write or insert and cannot change it.
- The hooks sit at the `Io` boundary: `EventIo` wraps an `Io`, and a `Db`
  wraps the `Io` it is given. Every read and write of `Core` passes them.
- Each event carries a free-form `context` naming who reads or writes, and
  a `depth` that ends hooks calling each other.
- Without hooks, `EventIo` calls the wrapped `Io` directly; existing users
  pay nothing and see no change.

## Before hooks

- `events.beforeRead(hook, options)` and `events.beforeWrite(hook, options)`
  return a function that removes the hook again.
- A hook returns nothing or `{ allow: true }`, `{ refuse: reason }`, or
  `{ filter }`. A refusal throws `DbHookRefusedError`; filters of several
  hooks apply together and drop rows from the result or from the data.
- `tables` limits a hook to some tables; its filter then sees only their
  rows. A filtered table that carried a `_hash` gets a new one.
- Reads covered: `readRows`, `readRowsByHashes`, `dump`, `dumpTable`,
  `rowCount`. Writes covered: `write`, `createOrExtendTable`. Table
  configurations, content types and `tableExists` pass unchanged.
- While read hooks are registered, the `Db` reads past its query cache and
  the row caches of `Core`: a cached row would skip a hook that decides
  anew on every read, e.g. after rights were taken away.

## Observers and Notify

- `events.afterWrite` and `events.afterInsert` start in a fixed order, are
  not awaited and only report their errors, as `Notify` always did.
- `Notify` keeps its API. Each callback becomes an insert observer of its
  route; `db.notify.notify(...)` calls `events.emitInsert(...)`.
- `registerObserver`, `unregisterObserver` and `unregisterAllObservers`
  behave exactly as before, including the logged error message.

## Order and loop protection

- Hooks run one after the other: higher `priority` first (default 0), then
  in the order of registration. The first refusal ends the operation.
- `event.io` is the `Io` a hook uses for reads and writes of its own. It
  runs the hooks again one level deeper. Past `maxDepth` (default 8) a
  `DbHookLoopError` ends the chain before any hook runs.
- A hook that writes past `event.io`, e.g. through a `Db` it captured, is
  not counted. The guide in `CLAUDE.md` says so.

## Context and other Ios

- `new Db(io, { events, context })` gives a `Db` an event model, which
  several `Db`s may share, and a context for all its reads and writes.
- `db.ioFor(context)` returns an `Io` on the same store whose reads and
  writes pass the same hooks with another context, e.g. to serve someone
  else from it. `events.io(io, context)` wraps any `Io` the same way.
- `MockHook` records what it sees and refuses or filters as configured:
  `MockHook.example(db.events, { refuseWrites: 'read only' })`.

## Result

- A test hook refuses an insert through `db.insert` and filters `db.get`;
  nothing is written, and the hidden rows do not reach the caller.
- All existing tests pass unchanged; coverage stays at 100 percent.
- The change is additive: the second constructor argument is optional.

## Open Points

- `Db.clone(io)` still creates a `Db` with an event model of its own.
- Writes a hook makes past `event.io` escape the loop protection.
