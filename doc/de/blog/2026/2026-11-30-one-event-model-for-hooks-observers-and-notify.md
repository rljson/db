<!--
@license
Copyright (c) rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# Ein Eventmodell für Hooks, Observer und Notify

## Motivation

- Code, der mitreden will, was eine `Db` liest und schreibt, hatte keinen
  Ort, an dem er sich einhängen konnte. `Notify` meldete Callbacks nur
  nach einem Insert, konnte nichts verhindern und sah weder einfaches Lesen
  noch Schreiben.
- Regeln, wer welche Zeilen sehen oder ändern darf, Automationen, die auf
  Schreibvorgänge reagieren, und Benachrichtigungen brauchen dasselbe:
  einen geordneten Ort vor und hinter jedem Lese- und Schreibvorgang.
- Mehrere Mechanismen nebeneinander wären sich über die Reihenfolge uneins
  und sähen jeweils nur einen Teil. Deshalb bekommt `db` ein einziges
  Eventmodell, und `Notify` zieht darauf um.

## Strategie

- Eine Klasse, `DbEvents`, hält alle Hooks und Observer einer `Db`.
- Hooks davor laufen vor einem Lese- oder Schreibvorgang und entscheiden:
  durchlassen, verbieten oder Zeilen filtern. Observer laufen danach und
  können nichts mehr ändern.
- Die Hooks sitzen an der `Io`-Grenze: `EventIo` umhüllt ein `Io`, und eine
  `Db` umhüllt das `Io`, das sie bekommt. Jeder Lese- und Schreibvorgang
  von `Core` läuft durch.
- Jedes Event trägt einen frei wählbaren `context`, der sagt, wer liest
  oder schreibt, und eine `depth`, die sich gegenseitig auslösende Hooks
  beendet.
- Ohne Hooks ruft `EventIo` das umhüllte `Io` direkt auf; bisherige Nutzer
  zahlen nichts und merken nichts.

## Hooks davor

- `events.beforeRead(hook, options)` und `events.beforeWrite(hook,
  options)` geben eine Funktion zurück, die den Hook wieder entfernt.
- Ein Hook gibt nichts oder `{ allow: true }`, `{ refuse: reason }` oder
  `{ filter }` zurück. Ein Verbot wirft `DbHookRefusedError`; die Filter
  mehrerer Hooks gelten zusammen und entfernen Zeilen aus dem Ergebnis oder
  aus den Daten.
- `tables` beschränkt einen Hook auf einige Tabellen; sein Filter sieht
  dann nur deren Zeilen. Eine gefilterte Tabelle mit `_hash` bekommt einen
  neuen.
- Abgedeckte Lesevorgänge: `readRows`, `readRowsByHashes`, `dump`,
  `dumpTable`, `rowCount`. Schreibvorgänge: `write`,
  `createOrExtendTable`. Tabellenkonfigurationen, Content Types und
  `tableExists` laufen unverändert durch.
- Ein neuer oder entfernter Lese-Hook leert den Query-Cache der `Db`,
  dessen Einträge unter den alten Hooks gelesen wurden.

## Observer und Notify

- `events.afterWrite` und `events.afterInsert` starten in fester
  Reihenfolge, werden nicht abgewartet und melden ihre Fehler nur, wie
  `Notify` es immer tat.
- `Notify` behält seine API. Jeder Callback wird ein Insert-Observer seiner
  Route; `db.notify.notify(...)` ruft `events.emitInsert(...)`.
- `registerObserver`, `unregisterObserver` und `unregisterAllObservers`
  verhalten sich genau wie vorher, samt geloggter Fehlermeldung.

## Reihenfolge und Schutz vor Endlosschleifen

- Hooks laufen nacheinander: höhere `priority` zuerst (Standard 0), dann in
  der Reihenfolge der Anmeldung. Das erste Verbot beendet den Vorgang.
- `event.io` ist das `Io`, über das ein Hook selbst liest und schreibt. Es
  lässt die Hooks eine Ebene tiefer erneut laufen. Jenseits von `maxDepth`
  (Standard 8) beendet `DbHookLoopError` die Kette, bevor ein Hook läuft.
- Schreibt ein Hook an `event.io` vorbei, etwa über eine gemerkte `Db`,
  zählt das nicht mit. `CLAUDE.md` hält das fest.

## Kontext und andere Ios

- `new Db(io, { events, context })` gibt einer `Db` ein Eventmodell, das
  sich mehrere `Db`s teilen können, und einen Kontext für alle ihre Lese-
  und Schreibvorgänge.
- `db.ioFor(context)` liefert ein `Io` auf denselben Store, dessen Lese-
  und Schreibvorgänge dieselben Hooks mit anderem Kontext durchlaufen, etwa
  um jemand anderen daraus zu bedienen. `events.io(io, context)` umhüllt
  jedes `Io` genauso.
- `MockHook` zeichnet auf, was er sieht, und verbietet oder filtert wie
  eingestellt: `MockHook.example(db.events, { refuseWrites: 'read only' })`.

## Ergebnis

- Ein Test-Hook verbietet einen Insert über `db.insert` und filtert
  `db.get`; nichts wird geschrieben, die verborgenen Zeilen erreichen den
  Aufrufer nicht.
- Alle bisherigen Tests laufen unverändert; die Abdeckung bleibt bei 100
  Prozent.
- Die Änderung ist rein additiv: das zweite Konstruktor-Argument ist
  optional.

## Offene Punkte

- `Db.clone(io)` erzeugt weiterhin eine `Db` mit eigenem Eventmodell.
- Schreibvorgänge, die ein Hook an `event.io` vorbei macht, entgehen dem
  Schutz vor Endlosschleifen.
