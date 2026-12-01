// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { Socket } from '@rljson/io';
import {
  AckPayload,
  ClientId,
  Conflict,
  ConflictCallback,
  ConnectorPayload,
  GapFillRequest,
  GapFillResponse,
  clientId as generateClientId,
  HistoryContext,
  historyContextOf,
  isRefStamp,
  RefStamp,
  Route,
  StampPayload,
  SyncConfig,
  SyncEventNames,
  syncEvents,
  timeId,
  validateHistoryContext,
} from '@rljson/rljson';

import { Db } from '../db.ts';

export type { ConnectorPayload } from '@rljson/rljson';
/**
 * Invoked for each deduplicated incoming ref. `predecessorRefs` carries the
 * causal predecessor *content refs* (shared identity across clients) when
 * `causalOrdering` is enabled, so the receiver can record correct ancestry in
 * its own InsertHistory. Empty/undefined for roots or when causal ordering is off.
 */
/**
 * Whether this advertisement is the newest thing its sender has said.
 *
 * A ref is a content hash: it identifies a STATE, and the same state can
 * legitimately recur, so nothing in the ref answers "is this news?". The
 * per-sender sequence does, and cheaply — without walking the ancestry DAG,
 * merging anything, or trusting the sender's view of the world.
 *
 * `false` means this sender has already advertised something later; the
 * payload is a re-advertisement or a straggler. It does NOT mean the content
 * is wrong, only that acting destructively on it is unsafe.
 *
 * `true` when the sequence is unavailable (`causalOrdering` or
 * `includeClientIdentity` off), because "unknown" must not silently become
 * "stale" and change behaviour for deployments carrying no metadata.
 */
export interface RefArrivalInfo {
  /** Predecessor content refs the sender declared, when causal ordering is on. */
  predecessorRefs?: string[];
  /**
   * Who or what caused the change, as the sender's insert history recorded
   * it. Pass it as `context` when writing the change, e.g.
   * `db.insertTrees(key, trees, { context: info.context })`, so the own
   * history names the same author. Absent when the sender recorded none.
   */
  context?: HistoryContext;
  /** See {@link RefArrivalInfo}. `true` when it cannot be determined. */
  isNewestFromSender: boolean;
  /**
   * Where a stamping hub placed the ref in the order it relays them.
   *
   * Absent when the hub does not stamp, or when the payload's stamp is
   * malformed — a stamp from the wire is checked before anybody orders by it.
   */
  stamp?: RefStamp;
}

/**
 * Invoked when the hub tells this connector the stamp a ref it SENT received.
 *
 * A hub forwards an announcement to every client but its sender, so this is
 * the only way a sender learns its own stamps.
 */
export type StampCallback = (ref: string, stamp: RefStamp) => void;

export type ConnectorCallback = (
  ref: string,
  predecessorRefs?: string[],
  info?: RefArrivalInfo,
) => Promise<any>;

/**
 * The event a hub's **state beacon** is sent on, for a route.
 *
 * `@rljson/server` sends the state it holds on it (`stateBeaconMs`), and
 * `@rljson/fs-agent`'s anti-entropy reads it off the socket. It lives here, and
 * only here, because it is defined by what the {@link Connector} does NOT do:
 * the connector never subscribes to this event, so nothing is applied because
 * of a beacon. A periodic announcement that did enter the apply path — the
 * bootstrap heartbeat — was measured net-harmful. Both packages import this;
 * neither spells the name out.
 * @param routeFlat - The route, as `Route.flat`.
 * @returns The event name.
 */
export const stateBeaconEvent = (routeFlat: string): string =>
  `${routeFlat}:state`;

export class Connector {
  private _origin: string;
  private _callbacks: ConnectorCallback[] = [];
  private _conflictCallbacks: ConflictCallback[] = [];
  private _stampCallbacks: StampCallback[] = [];
  /**
   * Refs that arrived before any callback was registered, in arrival order.
   *
   * A QUEUE, not a slot. It held exactly one for most of this class's life,
   * and an arrival replaced the one already parked — which drops a ref that
   * was never delivered and never will be, because nothing re-advertises it.
   * That loss is invisible in a two-party test and needs message density in
   * the pre-listen window to show up at all.
   */
  private _missed: Array<{
    ref: string;
    predecessorRefs?: string[];
    info?: RefArrivalInfo;
  }> = [];
  private _lastSentRef: string | null = null;

  private _isListening: boolean = false;

  // Two-generation dedup sets — bounded memory
  private _sentRefsCurrent: Set<string> = new Set();
  private _sentRefsPrevious: Set<string> = new Set();
  private _receivedRefsCurrent: Set<string> = new Set();
  private _receivedRefsPrevious: Set<string> = new Set();
  private readonly _maxDedup: number;

  // Sync protocol state
  private readonly _syncConfig: SyncConfig | undefined;
  private readonly _clientId: ClientId | undefined;
  private readonly _events: SyncEventNames;
  private _seq: number = 0;
  // Predecessor *content refs* (not timeIds) attached to the next send. Refs are
  // the only identity shared across clients, so the receiver can map them to its
  // own local ancestry. Auto-populated from the InsertHistoryRow on db inserts.
  private _lastPredecessors: string[] = [];
  private _peerSeqs: Map<ClientId, number> = new Map();

  constructor(
    private readonly _db: Db,
    private readonly _route: Route,
    private readonly _socket: Socket,
    syncConfig?: SyncConfig,
    clientIdentity?: ClientId,
  ) {
    this._origin = timeId();
    this._syncConfig = syncConfig;
    this._events = syncEvents(this._route.flat);

    // Resolve client identity
    if (clientIdentity) {
      this._clientId = clientIdentity;
    } else if (syncConfig?.includeClientIdentity) {
      this._clientId = generateClientId();
    }

    this._maxDedup = syncConfig?.maxDedupSetSize ?? 10_000;

    this._init();
  }

  // ...........................................................................
  /**
   * Sends a ref to the server via the socket.
   * Enriches the payload based on SyncConfig flags.
   * @param ref - The ref to send
   * @param opts - `stamp`: a stamp the ref already carries, for a ref that is
   *   forwarded or announced again. A stamping hub keeps a payload's stamp
   *   instead of minting a second one. A malformed stamp is not sent.
   */
  send(ref: string, opts?: { stamp?: RefStamp; context?: HistoryContext }) {
    if (this._hasSentRef(ref) || this._hasReceivedRef(ref)) return;

    this._addSentRef(ref);

    // Do NOT clear _missed here. The bootstrap ref must survive
    // until listen() is called so the callback receives the server's
    // latest state. Previously, clearing it caused a race:
    // syncToDb's send() would discard the bootstrap, and the
    // subsequent listen() in syncFromDb would get nothing — leaving
    // the client permanently stuck.

    const payload: ConnectorPayload = {
      o: this._origin,
      r: ref,
    };

    if (this._syncConfig?.includeClientIdentity && this._clientId) {
      payload.c = this._clientId;
      payload.t = Date.now();
    }

    if (this._syncConfig?.causalOrdering) {
      payload.seq = ++this._seq;
      if (this._lastPredecessors.length > 0) {
        payload.p = [...this._lastPredecessors];
      }
    }

    if (isRefStamp(opts?.stamp)) {
      payload.stamp = opts.stamp;
    }

    if (opts?.context) {
      payload.ctx = opts.context;
    }

    this._lastSentRef = ref;
    this.socket.emit(this._events.ref, payload);
  }

  // ...........................................................................
  /**
   * Sends a ref and waits for server acknowledgment.
   * Only meaningful when `syncConfig.requireAck` is `true`.
   * @param ref - The ref to send
   * @returns A promise that resolves with the AckPayload
   */
  async sendWithAck(ref: string): Promise<AckPayload> {
    const timeoutMs = this._syncConfig?.ackTimeoutMs ?? 10_000;

    return new Promise<AckPayload>((resolve, reject) => {
      const timeout = setTimeout(() => {
        this._socket.off(this._events.ack, handler);
        reject(new Error(`ACK timeout for ref ${ref} after ${timeoutMs}ms`));
      }, timeoutMs);

      const handler = (ack: AckPayload) => {
        if (ack.r === ref) {
          clearTimeout(timeout);
          this._socket.off(this._events.ack, handler);
          resolve(ack);
        }
      };

      // Register listener BEFORE send so synchronous ACK is not lost
      this._socket.on(this._events.ack, handler);
      this.send(ref);
    });
  }

  // ...........................................................................
  /**
   * Sets the causal predecessors (content refs) attached to the next send.
   * Normally auto-populated from the InsertHistoryRow; exposed for tests/manual
   * control.
   * @param predecessors - The predecessor content refs
   */
  setPredecessors(predecessors: string[]) {
    this._lastPredecessors = predecessors;
  }

  // ...........................................................................
  /**
   * Registers a callback for incoming refs on this route.
   *
   * Incoming refs are processed through the full sync pipeline:
   * origin filtering, dedup, gap detection, and ACK.
   *
   * @param callback - The callback to invoke with each deduplicated incoming ref
   */
  listen(callback: ConnectorCallback) {
    // A connector that was torn down is deaf, and appending a callback does not
    // change that: `tearDown()` removes the SOCKET observers, while `listen()`
    // only registers interest. Nothing reconnected the two.
    //
    // That gap is not theoretical. `@rljson/server`'s `Node.restartAgent()`
    // rebuilds the agent "from existing transport": stopping the old agent tears
    // this connector down, and the new agent then calls `listen()` on it and
    // hears nothing, ever. On the four-node lab that is `snapshot-bootstrap` —
    // reset a client, restart its agent, wait for it to bootstrap — which has
    // been red on every run the suite has ever produced.
    //
    // Registering interest in a torn-down connector is a statement that it is
    // wanted again, so re-arm it.
    if (!this._isListening) {
      this._init();
    }

    this._callbacks.push(callback);

    // Replay ref that arrived before any callback was registered.
    // This fixes the bootstrap race: the server sends the latest ref
    // immediately on connect, but the Connector may be constructed
    // before listen() is called. Without replay, that initial ref is
    // added to the dedup set (so it won't fire again) but no callback
    // ever sees it.
    if (this._missed.length > 0) {
      const missed = this._missed;
      this._missed = [];
      // Replayed in ARRIVAL order. An older state replayed before a newer one
      // converges on the newer, and an older one that is genuinely superseded
      // is dropped downstream by the staleness check rather than here — which
      // is what makes replaying all of them safe now and did not before.
      void (async () => {
        for (const m of missed) {
          /* v8 ignore next -- @preserve */
          await Promise.resolve(
            callback(m.ref, m.predecessorRefs, m.info),
          ).catch(console.error);
        }
      })();
    }
  }

  // ...........................................................................
  /**
   * Registers a callback for the stamps a stamping hub gives the refs this
   * connector sends. A hub that does not stamp never calls it.
   * @param callback - Called with the ref and its stamp
   * @returns A function that removes the callback
   */
  onStamp(callback: StampCallback): () => void {
    this._stampCallbacks.push(callback);
    return () => {
      this._stampCallbacks = this._stampCallbacks.filter((c) => c !== callback);
    };
  }

  // ...........................................................................
  /**
   * Registers a callback that fires when a DAG conflict is detected.
   *
   * A conflict occurs when the InsertHistory for this route's table
   * has multiple "tips" (leaf nodes), indicating concurrent writes
   * from different clients that have not yet been merged.
   *
   * Detection-only: the callback receives a `Conflict` object
   * describing the branches. Resolution is left to upper layers.
   * @param callback - Invoked with the detected Conflict
   */
  onConflict(callback: ConflictCallback) {
    this._conflictCallbacks.push(callback);
  }

  // ...........................................................................
  /**
   * Forget every ref this connector has already delivered.
   *
   * The received set records what a LISTENER has been told about, so it belongs
   * to that listener and not to the socket underneath it. A transport can
   * outlive the thing consuming it: restarting an agent on an existing
   * connection rebuilds the agent while keeping this connector, and the new
   * agent then inherits conclusions drawn for one whose state no longer exists.
   *
   * That is not academic. An agent restarted onto an emptied folder needs its
   * peers to re-send the state it lost — and those peers answer with exactly
   * the ref this connector had already delivered to the previous agent, so it
   * was dropped here before the new one ever saw it, and the folder stayed
   * empty. Refs are content hashes, so "already delivered" and "no longer
   * needed" are not the same claim.
   *
   * Cheap to be wrong about: a redelivered ref whose state the folder already
   * holds costs one content comparison and is then skipped.
   */
  resetReceived(): void {
    this._receivedRefsCurrent.clear();
    this._receivedRefsPrevious.clear();
  }

  /**
   * Removes a ref from the received-dedup set so a later re-advertisement of
   * the same ref (e.g. the server's bootstrap heartbeat, which only re-sends
   * the *latest* ref) is delivered to listeners again instead of being
   * silently deduplicated.
   *
   * A ref is added to the dedup set the instant it is *received* — before the
   * listener callback (which materializes it) has a chance to succeed. If that
   * apply step fails terminally, the ref is stuck in the dedup set forever and
   * the heartbeat can never heal it. Consumers whose apply failed call this so
   * recovery becomes eventually-consistent rather than permanent loss.
   * @param ref - The ref to allow re-delivery for.
   */
  invalidateReceived(ref: string): void {
    this._receivedRefsCurrent.delete(ref);
    this._receivedRefsPrevious.delete(ref);
  }

  // ...........................................................................
  /**
   * Removes a ref from BOTH dedup sets, so this connector may send it again.
   *
   * {@link send} drops a ref it has already sent OR already received, which
   * assumes a ref describes a state reached once and never returned to. That
   * holds for an append-only stream and fails for content-addressed state: a
   * folder that goes A → B → A re-derives A's exact ref, and the return trip
   * is discarded as a duplicate. A file created and then deleted within one
   * session is precisely that shape, and its deletion reached no peer at all.
   *
   * Callers use this when they move OFF a ref: the ref no longer describes
   * their state, so a later return to it is real news rather than an echo.
   * Refs that still describe the current state stay deduped, so ordinary
   * bounce-back suppression is untouched.
   * @param ref - The ref to allow re-sending for.
   */
  invalidateSent(ref: string): void {
    this._sentRefsCurrent.delete(ref);
    this._sentRefsPrevious.delete(ref);
    this.invalidateReceived(ref);
  }

  // ...........................................................................
  /**
   * Returns the current sequence number.
   * Only meaningful when `causalOrdering` is enabled.
   */
  get seq(): number {
    return this._seq;
  }

  // ...........................................................................
  /**
   * Returns the stable client identity.
   * Only available when `includeClientIdentity` is enabled.
   */
  get clientIdentity(): ClientId | undefined {
    return this._clientId;
  }

  // ...........................................................................
  /**
   * Returns the sync configuration, if any.
   */
  get syncConfig(): SyncConfig | undefined {
    return this._syncConfig;
  }

  // ...........................................................................
  /**
   * Returns the typed event names for this connector's route.
   */
  get events(): SyncEventNames {
    return this._events;
  }

  // ######################
  // Private
  // ######################

  private _init() {
    this._registerSocketObserver();
    this._registerBootstrapHandler();
    this._registerStampHandler();
    this._registerDbObserver();
    this._registerConflictObserver();

    if (this._syncConfig?.causalOrdering) {
      this._registerGapFillHandler();
    }

    this._isListening = true;
  }

  public tearDown() {
    this._socket.removeAllListeners(this._events.ref);
    this._socket.removeAllListeners(this._events.bootstrap);
    this._socket.removeAllListeners(this._events.stamp);

    if (this._syncConfig?.causalOrdering) {
      this._socket.removeAllListeners(this._events.gapFillRes);
    }

    if (this._syncConfig?.requireAck) {
      this._socket.removeAllListeners(this._events.ack);
    }

    this._db.unregisterAllObservers(this._route);
    this._db.unregisterAllConflictObservers(this._route);

    this._isListening = false;
  }

  // ...........................................................................
  // Two-generation dedup helpers
  // ...........................................................................

  private _hasSentRef(ref: string): boolean {
    return this._sentRefsCurrent.has(ref) || this._sentRefsPrevious.has(ref);
  }

  private _addSentRef(ref: string): void {
    this._sentRefsCurrent.add(ref);
    if (this._sentRefsCurrent.size >= this._maxDedup) {
      this._sentRefsPrevious = this._sentRefsCurrent;
      this._sentRefsCurrent = new Set();
    }
  }

  private _hasReceivedRef(ref: string): boolean {
    return (
      this._receivedRefsCurrent.has(ref) || this._receivedRefsPrevious.has(ref)
    );
  }

  private _addReceivedRef(ref: string): void {
    this._receivedRefsCurrent.add(ref);
    if (this._receivedRefsCurrent.size >= this._maxDedup) {
      this._receivedRefsPrevious = this._receivedRefsCurrent;
      this._receivedRefsCurrent = new Set();
    }
  }

  private _notifyCallbacks(
    ref: string,
    predecessorRefs?: string[],
    info?: RefArrivalInfo,
  ) {
    if (this._callbacks.length === 0) {
      // No callbacks registered yet — queue for replay on first listen().
      //
      // This used to be a one-ref slot, and an arrival REPLACED whatever was
      // parked, on the reasoning that the newer ref describes the newer state.
      // Two things were wrong with that.
      //
      // The replaced ref was marked received the instant it arrived and was
      // then neither delivered nor retired, so it stayed "already received"
      // for the life of the connector. Refs are content hashes, so that does
      // not merely lose a notification — it blocks the STATE. A peer that
      // later returns the data to exactly that state re-derives that exact ref
      // and its advertisement is dropped here, before any listener exists to
      // see it. (Retiring the replaced ref on eviction fixed that half.)
      //
      // The other half is simpler and was the real cost: the evicted ref was
      // never delivered, and nothing re-advertises it. Every mechanism tried
      // for getting a rejoining node its missed state — a periodic broadcast,
      // and a bounded per-connection retry — works by putting MORE messages
      // into exactly this window, so each one lost more here than it delivered.
      // That is why four attempts in a row regressed and none of them was
      // diagnosed: the fault was never in the mechanism.
      //
      // Queue them instead. Replaying an older state before a newer one
      // converges on the newer, and an older state that is genuinely
      // superseded is now dropped by the per-sender staleness check downstream
      // — which is what makes replaying all of them safe today and did not
      // before that check existed.
      this._missed.push({ ref, predecessorRefs, info });
      return;
    }
    /* v8 ignore next -- @preserve */
    Promise.all(
      this._callbacks.map((cb) => cb(ref, predecessorRefs, info)),
    ).catch((err) => {
      console.error(`Error notifying connector callbacks for ref ${ref}:`, err);
    });
  }

  /**
   * Handles a ref arriving from the wire.
   * @param payload - The incoming payload.
   * @param fromBootstrap - Whether it arrived on the bootstrap channel. A
   *   bootstrap is the server ANNOUNCING current state, not a link in a
   *   per-sender chain, so gap detection is skipped for it — a late joiner
   *   would otherwise see its first announcement as a gap and ask the server
   *   to replay history that it never missed. Staleness is still computed:
   *   that is the whole point of the sequence being there.
   */
  /**
   * Shortest gap between two gap-fill requests from this connector.
   *
   * Small enough that a genuine gap is filled without a person noticing, large
   * enough that a self-feeding storm cannot cost the hub more than a handful of
   * answers per second. See {@link Connector._mayAskForGapFill}.
   */
  static gapFillMinIntervalMs = 250;

  /** When the last gap-fill request went out, for the rate limit. */
  private _lastGapFillAskedAt = 0;

  private _processIncoming(payload: ConnectorPayload, fromBootstrap = false) {
    const ref = payload.r;

    // A repeated ref is usually an echo — and on a large folder it is
    // routinely not.
    //
    // A ref is a content hash, so a folder that RETURNS to an earlier state
    // re-derives that state's exact ref. Deleting one file out of a big folder
    // does precisely that: the result is a state every peer already saw
    // streaming past while it was catching up, so every peer dropped the
    // deletion here as already-received and the file came back.
    //
    // Measured on four machines: with 1 200 files seeded, the tree converged on
    // all four nodes and an added file propagated — and a deletion reached
    // nobody, with no apply attempted anywhere, because it never got past this
    // line.
    //
    // The sequence tells the two apart. An echo carries a number this sender
    // has already used; a genuine return to an old state is the sender's NEXT
    // message and carries a higher one. Where the sequence is not available
    // there is nothing to distinguish them by, and the dedup stands as before.
    if (this._hasReceivedRef(ref)) {
      const seqIsNewer =
        this._syncConfig?.causalOrdering === true &&
        payload.seq != null &&
        payload.c != null &&
        payload.seq > (this._peerSeqs.get(payload.c) ?? 0);
      /* v8 ignore next -- @preserve */
      if (!seqIsNewer) return;
    }

    // Gap detection
    // Is this the newest thing this sender has said? Answered here because
    // this is where the per-sender sequence already lives — the same number
    // gap detection keys on. Unknown (no sequence, no sender id) answers
    // `true`: "unknown" must not silently become "stale".
    let isNewestFromSender = true;
    if (this._syncConfig?.causalOrdering && payload.seq != null && payload.c) {
      isNewestFromSender = payload.seq > (this._peerSeqs.get(payload.c) ?? 0);
    }

    let gapReq: GapFillRequest | undefined;
    if (
      !fromBootstrap &&
      this._syncConfig?.causalOrdering &&
      payload.seq != null &&
      payload.c
    ) {
      const lastSeq = this._peerSeqs.get(payload.c) ?? 0;
      if (payload.seq > lastSeq + 1) {
        // Gap detected — request fill (sent below, once this payload is done)
        gapReq = {
          route: this._route.flat,
          afterSeq: lastSeq,
        };
      }
      this._peerSeqs.set(payload.c, payload.seq);
    }

    // A bootstrap skips gap detection but must still move the high-water mark,
    // or every repeat of the same announcement would read as new again.
    if (fromBootstrap && payload.seq != null && payload.c) {
      const lastSeq = this._peerSeqs.get(payload.c) ?? 0;
      if (payload.seq > lastSeq) this._peerSeqs.set(payload.c, payload.seq);
    }

    this._addReceivedRef(ref);
    // `payload.p` carries the sender's predecessor content refs (shared
    // identity) so the receiver can record correct local ancestry.
    const info: RefArrivalInfo = {
      predecessorRefs: payload.p,
      isNewestFromSender,
    };
    if (isRefStamp(payload.stamp)) info.stamp = payload.stamp;
    // A context from the wire is checked before anybody records it
    if (
      payload.ctx !== undefined &&
      validateHistoryContext(payload.ctx).length === 0
    ) {
      info.context = payload.ctx;
    }
    this._notifyCallbacks(ref, payload.p, info);

    // Send individual client ACK if required
    if (this._syncConfig?.requireAck) {
      this._socket.emit(this._events.ackClient, { r: ref });
    }

    // Ask for the gap only now, with this payload fully recorded. A
    // synchronous socket answers inside `emit`, and when the missing message
    // never reached the hub the answer carries THIS payload again: asked any
    // earlier, it reopened the same gap and recursed until the stack
    // overflowed, or delivered this ref twice.
    if (gapReq && this._mayAskForGapFill()) {
      this._socket.emit(this._events.gapFillReq, gapReq);
    }
  }

  /**
   * Whether another gap-fill request may go out now.
   *
   * ## Why a rate limit and not a suppression
   *
   * A gap-fill answer is processed ref by ref through
   * {@link Connector._processIncoming}, so any ref in it that jumps ANOTHER
   * sender's sequence opens a second gap and asks again. Each answer carries the
   * hub's whole matching ref log, so each round trip is expensive on the hub:
   * on 2026-09-29 the cloud EventHub served **858 of them in 18.2 seconds** and
   * died of `FATAL ERROR: Reached heap limit`, the heap at 990 MB, inside
   * socket.io's outbound packet encoder — 124-203 kB of `JSON.stringify` per
   * answer, built synchronously, faster than the collector could keep up.
   *
   * The tempting fix is to mark replayed refs the way a bootstrap is marked and
   * skip gap detection for them. **That loses refs.** A gap-fill answer is
   * filtered by one `afterSeq` across every sender in the log, so it routinely
   * carries refs from senders whose own gaps it does not fill. Skipping
   * detection would move those senders' high-water marks past refs that were
   * never delivered, and nothing would ever ask for them again.
   *
   * So the rate is bounded instead of the detection. A storm collapses to a few
   * requests; every gap is still detected, and the next live ref re-opens any
   * request this window dropped. Nothing is permanently suppressed, which is the
   * property that makes this safe to put in the convergence path.
   * @returns Whether to send it.
   */
  private _mayAskForGapFill(): boolean {
    const now = Date.now();
    if (now - this._lastGapFillAskedAt < Connector.gapFillMinIntervalMs) {
      return false;
    }
    this._lastGapFillAskedAt = now;
    return true;
  }

  private _registerSocketObserver() {
    this.socket.on(this._events.ref, (p: ConnectorPayload) => {
      if (p.o === this._origin) {
        return;
      }

      this._processIncoming(p);
    });
  }

  private _registerGapFillHandler() {
    this._socket.on(this._events.gapFillRes, (res: GapFillResponse) => {
      for (const p of res.refs) {
        // The hub answers from its whole log, our own refs included.
        if (p.o === this._origin) continue;
        this._processIncoming(p);
      }
    });
  }

  /**
   * Listens for bootstrap messages from the server.
   * The server sends the latest ref on connect and optionally via heartbeat.
   * _processIncoming handles dedup so already-seen refs are filtered out.
   */
  private _registerBootstrapHandler() {
    this._socket.on(this._events.bootstrap, (p: ConnectorPayload) => {
      // A bootstrap gets the same self-filter as an ordinary ref.
      //
      // It did not, and that is the hole the agent has been patching around.
      // The `ref` channel drops a payload whose origin is this connector's own;
      // the bootstrap channel handed it straight through. So a client could be
      // sent its OWN state back, apply it over a newer local edit, and destroy
      // that edit — which is precisely what `FsAgent` now guards against by
      // remembering the last ref it sent.
      //
      // Harmless until the server starts naming the originating client:
      // today's bootstrap carries `__server__`, which never equals a client's
      // origin, so this changes nothing on its own. It is the receiving half of
      // the fix, landed first so the sending half cannot arrive unguarded.
      if (p.o === this._origin) {
        return;
      }

      this._processIncoming(p, true);
    });
  }

  /**
   * Listens for the stamp the hub gave a ref this connector sent.
   * A malformed notice is dropped.
   */
  private _registerStampHandler() {
    this._socket.on(this._events.stamp, (p: StampPayload) => {
      if (typeof p?.r !== 'string' || !isRefStamp(p.stamp)) return;
      for (const cb of this._stampCallbacks) {
        cb(p.r, p.stamp);
      }
    });
  }

  private _registerConflictObserver() {
    this._db.registerConflictObserver(this._route, (conflict: Conflict) => {
      for (const cb of this._conflictCallbacks) {
        cb(conflict);
      }
    });
  }

  private _registerDbObserver() {
    this._db.registerObserver(this._route, async (ins) => {
      const tableKey = this.route.root.tableKey;
      const ref = (ins as any)[tableKey + 'Ref'] as string;
      /* v8 ignore next -- @preserve */
      if (this._hasSentRef(ref)) {
        return;
      }

      // Auto-populate predecessors from the InsertHistoryRow, translating each
      // local predecessor timeId into its shared *content ref*. timeIds are
      // per-db (not shared across clients); the content ref is the only stable
      // cross-client identity, so the wire carries refs.
      if (this._syncConfig?.causalOrdering && ins.previous?.length) {
        const refs: string[] = [];
        for (const timeId of ins.previous) {
          const predRef = await this._db.getRefOfTimeId(tableKey, timeId);
          /* v8 ignore next -- @preserve a stored predecessor always has a ref */
          if (predRef) {
            refs.push(predRef);
          }
        }
        this._lastPredecessors = refs;
      }

      this.send(ref, { context: historyContextOf(ins) });
    });
  }

  get socket() {
    return this._socket;
  }

  get route() {
    return this._route;
  }

  get origin() {
    return this._origin;
  }

  get isListening() {
    return this._isListening;
  }

  get lastSentRef(): string | null {
    return this._lastSentRef;
  }
}
