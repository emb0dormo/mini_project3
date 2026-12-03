# Proposed Live Migration Protocol

This is a design, not an implemented feature. The executable model in
`micro-redis/tests/migration_model.rs` checks selected ordering scenarios; it
does not prove that the eventual TCP implementation is correct.

## Goal and assumptions

Move one hash interval from source S to destination D without losing
acknowledged writes, serving the same key on two nodes, or stopping commands
outside that interval. Membership changes are serialized. Processes do not
crash, and messages are delivered, although they may be slow. The current
supported commands do not delete keys.

The coordinator compares the old and desired consistent-hash rings. Using the
union of their distinct vnode boundaries and the ring's existing collision
ordering, it computes intervals `(previous, boundary]` and identifies each
interval whose owner changes. Wraparound and equal-position vnode collisions
must use the same ordering as key lookup. It moves intervals one at a time.

## Routing during a membership change

Until every interval has moved, neither the old nor the final ring alone
describes ownership. The coordinator must publish an **effective routing view**:
the old and desired rings plus the set of intervals already transferred.
Each interval's effective owner is S before its cutover and D afterwards.
The view has a monotonically increasing epoch; publishing a changed view
always uses a new epoch. When the last interval finishes, the effective view
is the desired ring.

The `RING` protocol can describe either a stable ring or a transition:
the latter includes each ring's vnode count and node addresses, followed by
the indices of transferred intervals ordered by inclusive end position.
Routers and storage nodes can decode this view. The actual coordinator only
publishes stable rings, and storage nodes do not update their view after startup.
Before migration is enabled, nodes must retain ownership decisions for
intervals they have moved even if other nodes or routers have older views.
A node may refuse an older view, but must never resume serving an interval
after it has retired it.

`micro_redis::routing::EffectiveRouting` implements the in-memory interval
calculation and partial owner lookup, but does not perform transfers. The
caller must only mark an interval transferred after its handoff. Publishing the
initial transition view and later replacing it with a final standalone ring
must each use a fresh epoch when they change the published view, including
when there are no intervals to transfer.

## Transfer one interval

1. **Prepare.** The coordinator identifies S and D and reserves a unique
   transfer ID and the next routing epoch. D prepares an inactive, empty
   staging area for this interval. S begins journaling changes for the
   interval. Starting the journal and capturing the list of existing keys
   must be atomic with respect to writes. A key created after this point is
   included through the journal even if it was absent from the initial list.
2. **Copy while live.** S continues to serve the interval. Each successful
   write updates the value and appends its complete post-write image to the
   journal under the same synchronization, before acknowledging the client.
   The journal assigns a strictly increasing sequence number within the
   transfer. S copies each initially listed key with its latest per-key
   sequence, plus journal images. Images include type and complete string or
   list value. D stages images but does not serve them.
3. **Catch up.** D applies an image only if its sequence is newer than the
   staged version of that key; an equal sequence is an idempotent duplicate.
   This prevents a delayed snapshot from replacing a newer journal image and
   avoids replaying a list push twice. S sends journal records until D is nearly
   caught up. Existing keys not modified since prepare use baseline sequence
   zero.
4. **Freeze and seal.** S atomically freezes the entire interval, including
   keys that do not yet exist. Requests in the interval wait or receive an
   explicit retryable *not executed* response. Writes completed before the
   freeze have their images in the journal. S sends all remaining records
   through the freeze watermark. D confirms receipt of every baseline key and
   all journal records through that watermark, then seals the transfer and
   rejects further images for its ID. No network operation is awaited while
   holding a database lock.
5. **Handoff.** S atomically retires the interval and refuses subsequent
   requests for it, reporting the reserved epoch. Only after S confirms
   retirement does D activate the sealed interval. The coordinator then
   publishes the new effective routing view at that epoch. Old routers sent to
   S refresh and retry; requests received during freeze wait or retry without
   being executed twice. During the gap between retirement and publication,
   routers may have to wait for the coordinator's new view.
6. **Finish.** Once cutover is published, S can discard its inactive copy and
   transfer journal. Proceed to the next interval. `add-node` or `remove-node`
   returns successfully only after every affected interval has moved and the
   final view is published. A removed node is then safe to shut down.

## Safety argument

- **Acknowledged writes survive:** each acknowledged write before freeze is in
  S's state and in its journal. The destination confirms all baseline images
  and every journal entry through the freeze watermark before activation.
  Versioned full images ensure delayed or duplicate messages cannot rewind
  state or duplicate a list push. Writes during freeze are not executed; they
  can be retried after cutover.
- **At most one active owner:** D's staging data cannot serve clients. S
  retires before D activates, so there may be a short interval with no
  serving owner, but not one with two. S's old data after cutover is inactive.
- **Stale routers:** S refuses requests once frozen or retired. Routers wait
  on a not-executed freeze response and refresh on an ownership refusal.
  A request with an unknown outcome after a network failure must not be
  blindly retried.
- **Unrelated keys:** ownership and the freeze apply only to the selected
  interval; unrelated key operations continue. Implementation must avoid long
  global critical sections and must not hold locks across network operations.

## Work required before implementation is safe

- The database can capture baseline keys and versioned write images locally
  and freeze the interval under the database lock, producing a final journal
  watermark. Requests for frozen keys are refused without execution;
  `with_data` is rejected entirely while frozen. Local resume requires the
  current freeze point, preserves the journal, and invalidates the old
  watermark. Its generation prevents stale resumes during this process's
  lifetime, including after reuse of a capture ID. Locally bound staging
  refuses inspection after resume. The caller must discard other staging from
  that freeze and must not resume after ownership handoff; these conditions
  are not enforced across nodes. Frozen captures cannot be
  cancelled. There is no live handoff. Routers
  retry `MRC.FROZEN`, but a retry can continue indefinitely after a client
  disconnects. The capture journal is unbounded;
  enumeration, value cloning, and `with_data` during capture can hold the
  global database lock for a long time. Do not enable it for live membership
  until these limits and the steps below are addressed.
- `Db::capture_staging` binds local staging to a capture instance. Sealing
  checks the active freeze, baseline, journal, and final images under the
  source lock. Inspection checks the same freeze while holding that lock;
  copied images alone are not authorization for a later handoff. The standalone
  `Staging` type still trusts its caller's baseline and watermark. Neither
  type installs or activates data, and both are unbounded. Local validation
  scans data under the source lock, so it is not suitable for live migration.
  Any production network protocol must associate staging with the correct
  source lifecycle and reject stale transfers across restarts.
- An experimental RESP transfer protocol and TCP receiver stage snapshots and
  journal images under a transfer ID. The receiver is not started by the
  storage binary, is unauthenticated and unbounded, and cannot install data or
  activate ownership. It trusts the supplied freeze point; a seal is not
  evidence of source retirement or that the source remains frozen. Used IDs
  and freeze generations are process-local. I/O failures are not retried
  because the outcome may be unknown.
- Coordinate staging invalidation with resume, and define safe abort,
  retirement, cleanup, and restart lifecycle transitions before connecting
  capture to a handoff. Freeze generations are not persisted across restarts.
- Implement coordinator publication and synchronized node updates for
  transitional views, extend and secure the internal transfer protocol, and handle
  disconnected clients during frozen-request retries.
- Allow an empty joining node to prepare for a transfer before it appears in
  the active ring; the current storage-node startup rejects nonmembers.
- Make ownership checking, data mutation, journal append, and the freeze fence
  properly synchronized. The current separate ownership check and global
  database mutex do **not** implement this protocol.
- Implement bounded/batched key enumeration and snapshotting. The current
  global database lock and cloning a large list can delay unrelated keys;
  address this before claiming the nonmoving-key latency requirement.
- Define journal buffering/backpressure and verify all baseline keys and
  sequence numbers are received before sealing. Slow networks and large
  remaining deltas can extend a freeze; measure moving and nonmoving p50/p99
  latency rather than claiming a fixed bound.
- Test repeated add/remove, new keys created during copying and freezing,
  string and list overwrites, stale and paused routers, duplicate or reordered
  transfer messages, wraparound intervals, and concurrent client traffic.
  Then run `mrc-check` and record results.
