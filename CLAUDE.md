# CLAUDE.md — @rljson/db

Database layer for the RLJSON ecosystem. Depends on `@rljson/rljson`, `@rljson/io`.

## Event model

- **One event model: `DbEvents`.** Hooks before reads and writes, observers
  after writes and inserts. Never add a second callback mechanism; `Notify`
  is a view onto `DbEvents` and keeps its API.
- **Every Io call of a `Db` passes `EventIo`.** `Core` gets the wrapped Io
  only. Code that reads or writes past it escapes every hook.
- **Hooks read and write through `event.io`**, which counts the depth.
  Anything else escapes the loop protection.
- **Who changed something lives on history rows only:** the history context
  goes into the columns `user` and `context` of insert and edit history rows,
  never into data rows, so equal data keeps its hash.
- **Without hooks, `EventIo` costs nothing:** it checks `hasReadHooks`,
  `hasWriteHooks`, `hasWriteObservers` before building an event.

<!-- helix:claude_md:start -->

@.claude/CLAUDE_dna_gg.md
@.claude/CLAUDE_dna_rljson.md

<!-- helix:claude_md:end -->
