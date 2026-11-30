# Permanent Cluster Host Removal

## Status and recommendation

Proposed; this document does not change runtime behavior.

Add an admin action, **Permanently remove host**, that can be submitted to any
surviving node. It creates a durable cluster membership retirement record for the
target `node_id`. Every node that receives the record excludes that identity from
distribution, replica accounting, discovery, and peer authorization. Connected
nodes forward the record; disconnected nodes catch up when they reconnect.

Treat retirement as permanent for that identity. A replacement host joins with a
new `node_id`, even when it reuses a hostname, address, or disks. A heartbeat must
never undo an administrator's removal.

Here, a host means a BerryKeep server-node identity. If an operating-system host
runs several server nodes, each identity is retired separately.

## Existing behavior and the gap

The current implementation already has some useful building blocks:

- `NodeStatus` distinguishes `Online` and `Offline`.
- Admin-authorized `DELETE /api/v1/cluster/nodes/{node_id}` calls
  `ClusterService::remove_node`, which removes the local descriptor and its
  replica and availability references, then persists the local topology.
- Placement normally selects online nodes. Placement snapshots also have an
  offline grace path, and remembered availability claims survive temporary
  outages to avoid unnecessary replication churn.
- Rendezvous discovery and enrollment register descriptors. Periodic workers
  synchronize availability, object metadata, and other control-plane state.
- Startup can reconstruct missing node descriptors from persisted replica rows.

The delete handler neither distributes a removal decision nor keeps a durable
record that the identity must stay absent. Discovery, enrollment, stale state,
or startup backfill can reintroduce it. Also, remembered availability claims
can continue affecting replica counts until explicitly removed.

The missing primitive is a replicated membership decision with precedence over
all descriptor and replica updates. Broadcasting the existing local delete once
would still lose the decision after a missed message or rediscovery.

## User-visible contract

1. Open the cluster host list on any surviving node and choose an offline host.
2. Select **Permanently remove host**. Show the hostname and full node ID, the
   last heartbeat, known replica impact, and remaining capacity/policy warnings.
3. Confirm the target ID and acknowledge that copies held only by this host may
   be unavailable. A required reason is recorded in the admin audit trail.
4. The receiving node persists and applies the retirement before acknowledging
   local success. Distribution repair is scheduled immediately.
5. Show propagation progress, for example, “Applied locally; 2 of 3 other known
   active nodes acknowledged; 1 disconnected.” Also show repair progress
   separately: propagation completion does not mean replacement copies exist.

Use existing admin authentication and audit infrastructure, with origin/CSRF
enforcement for browser-authenticated mutations. Clients and unauthenticated
setup sessions cannot create retirements. The first version rejects self-removal
and targets that are locally online; graceful draining and forced removal of a
live node are separate work.
“Offline” is a local observation, so this check cannot prove that the target is
globally dead. The confirmation makes the administrator's intent explicit.

Do not require a majority or a response from the dead host. A surviving node in a
two-node cluster must be able to retire its failed peer. This deliberately allows
an administrator in a partition to make a permanent decision; reciprocal removals
in separate partitions remain permanent on reconciliation. There is no automatic
undo or majority election to resolve them.

## Durable membership model

Introduce a small membership module in `server-node-sdk`, separate from HTTP
handlers, with an append-only set of typed retirement records:

```text
NodeRetirement {
    schema_version,
    retirement_id,          // unique operation ID
    cluster_id,
    target_node_id,
    initiated_by_node_id,
    actor_audit_reference,
    reason,
    created_at_unix         // display/audit only
}
```

The effective retired set is the set of all target IDs in valid records. Merge
records by set union; deduplicate by `retirement_id` and reject conflicting
payloads for an existing ID. Concurrent retirements of the same target are
harmless and retain their audit records. Neither clock ordering nor a global
revision counter decides whether a node is retired.

Persist records through the metadata-store abstraction in both SQLite and Turso,
with a target-ID index and durable per-peer delivery receipts. Bound record size
and reason length. Keep records indefinitely in the first version; ordinary
object tombstone retention must not remove membership retirements. A future
compaction must retain the effective retired-ID set and its audit provenance.

The authoritative write is the retirement record. Serialize membership changes,
commit the record, then publish the exclusion and remove the target's in-memory
descriptor/claims together under the cluster lock before acknowledging. Derived
topology persistence can be retried because startup always loads retirements
first and filters descriptors, replica views, and replica-row backfill through
them. A failure to load retirement state must fail closed for cluster activity,
rather than treating the retired set as empty.

Crash recovery must handle a crash after the record commit but before projection
cleanup, and old topology writes must never overwrite the retirement table. A
local membership generation invalidates cached snapshots; it is an optimization,
not a cluster-wide ordering authority.

## Propagation from one node

Extend the existing authenticated peer control plane with a bounded membership
exchange. Use `execute_peer_request` so direct and relayed transports follow the
same behavior. An initial wire contract can be:

```text
POST /cluster/membership/retirements       # bounded batch; persist, apply, receipt
GET  /cluster/membership/retirements       # bounded, paginated catch-up
```

Both are internal peer endpoints. Check the caller's cluster binding and current
membership authorization on every request. Admin creation and peer replication
are separate entry points: a peer forwards existing records with provenance; it
does not invoke the browser/admin action. This follows the existing trusted-peer
model and does not add protection against a compromised authorized cluster node.
Previously accepted records remain effective if their initiating node is later
retired; forwarding by another authorized member does not require that origin to
remain online or admitted.

On local creation or first import:

1. Persist and apply the record, then schedule repair.
2. Wake a bounded control-plane worker to send it to every known non-retired
   peer, including peers currently marked offline. A heartbeat timeout must not
   permanently prevent delivery attempts.
3. Each receiver acknowledges only after durable persistence and local exclusion,
   then forwards the record to its own peers. This reaches transitively connected
   nodes without requiring the initiating node to know the entire topology.
4. Retry unacknowledged deliveries with backoff across process restarts. Periodic
   pull reconciliation also repairs missing records if the origin is unavailable.

Reuse the peer synchronization lifecycle and the bounded `control-plane` delivery
direction in [Cluster Configuration Strategy](cluster-configuration-strategy.md).
Membership work needs its own small worker budget so a bulk object transfer or a
slow peer cannot block it. Do not add another transport, leader election, or an
independent configuration replication framework for this action.

The records need a dedicated membership store/exchange because they must load
before admission and distribution, independently of object placement and object
read permissions. A mutable settings object selected by a preferred head would
also risk hiding concurrent retirement records. Ordinary user object writes must
never be able to create or erase membership decisions.

```mermaid
sequenceDiagram
    actor Admin
    participant A as Node A
    participant B as Node B
    participant C as Node C (initially disconnected)
    Admin->>A: Permanently remove dead node D
    A->>A: Persist retirement; exclude D; schedule repair
    A->>B: Replicate retirement
    B->>B: Persist retirement; exclude D; schedule repair
    B-->>A: Durable application receipt
    Note over A,C: C remains pending while disconnected
    C->>B: Reconnect; exchange membership first
    B-->>C: Retirement of D
    C->>C: Persist retirement; exclude D before distribution
```

Run catch-up on peer connection/reconnection and enrollment before making the
peer eligible for normal distribution. A previously unseen peer may use a
restricted authenticated bootstrap exchange to obtain membership state; ordinary
peer operations still require admission. Keep connection candidates separate
from active membership so discovery alone cannot bypass this gate.

At startup, apply locally persisted retirements before registering the local
descriptor or starting workers. A node that learns its own identity is retired
enters quarantine: stop placement, repairs, peer data service, presence
registration, and certificate renewal; retain local administrative recovery and
stored data. The peer receiving its reconnect first can return an authenticated
`node_retired` result with the matching record through the restricted bootstrap
exchange. Persist that record locally before entering quarantine. The restricted
path may return an already-known retirement to its target, but must not accept
new decisions or data operations from a retired caller.

This is eventual propagation. A partitioned node cannot know about a new decision
until communication resumes, and a disconnected surviving node may continue
using its old view. Immediate exclusion everywhere during a partition would
require stronger coordination and reduced availability. If the only node holding
an accepted record is permanently lost before dissemination, that record cannot
survive; local acceptance and replication receipts must remain distinguishable.

## Applying the decision everywhere it matters

Use one membership predicate in the functional core:

```text
is_active_member(node_id) = admitted(node_id) && !retired(node_id)
is_placement_candidate(node_id) = is_active_member(node_id) && health_allows(node_id)
```

Retirement always overrides health and offline grace. Apply the predicate to:

| Area | Required behavior after local application |
| --- | --- |
| Rendezvous, heartbeats, registration, enrollment | Never insert or revive the retired ID; reject re-enrollment of that identity. |
| Placement and offline-grace snapshots | Exclude the ID from rendezvous hashing and label/capacity calculations. |
| Replica and availability views | Remove claims for base keys and historical version subjects; reject late claims for that ID. |
| Repair and cleanup workers | Exclude the ID as source, destination, current copy, and cleanup target; recheck membership when executing queued work. |
| Reads and chunk recovery | Remove the ID from source selection and stop retrying it. |
| Cluster summaries and metadata quorum calculation | Count admitted, non-retired identities only; keep retirement history in a separate admin view. |
| Peer requests and certificate renewal | Reject the retired identity despite a still-valid certificate, including requests over an already-open session. |
| Client node discovery | Exclude it from server-provided node lists; client refresh removes obsolete candidates. |

An executing task may hold a snapshot taken before retirement. Revalidate its
membership generation and the target/source IDs before network side effects,
publishing availability, or deleting data. Cancel queued work for the target;
stale completions must not restore its claims. Bytes already in flight cannot be
recalled, but their completion cannot make the retired identity a member again.

Keep the configured replication factor and label constraints unchanged. If too
few eligible nodes or failure domains remain, report the deficit explicitly;
do not interpret a shorter placement list as full policy satisfaction. Recompute
metadata quorum from the effective membership, but do not present this as a new
consensus protocol: nodes with different partitioned views can compute different
quorums until reconciliation.

Removal does not delete objects, versions, chunks, or surviving replicas. If the
target held the only copy, report the affected data as unavailable and preserve
its metadata for recovery. Do not run extra destructive cleanup just because
membership changed. A retired machine that returns can supply data only through
an explicit recovery/import flow or after fresh enrollment under a new identity.

Server membership propagation does not instantly revoke cached client addresses
or shut down a physically isolated machine. Clients converge on their next
discovery refresh; forced remote shutdown and global rendezvous/client revocation
are outside this proposal.

## API and compatibility

Suggested admin endpoints:

```text
POST /api/v1/auth/cluster/nodes/{node_id}/retire
GET  /api/v1/auth/cluster/retirements/{retirement_id}
GET  /api/v1/auth/cluster/retirements
```

Creation accepts a required reason, explicit target confirmation, and an
idempotency key. Return `202 Accepted` with the stable operation ID, local
application status, and propagation status. An identical retry returns the same
operation; a reused idempotency key with different parameters is a conflict.
Store the idempotency mapping atomically with the record. A request through a
different node after an uncertain response may discover the existing record or
create another harmless retirement of the same target.

Report per-peer application receipts separately from repair results. The initial
recipient set consists of the other known non-retired members; newly discovered
members also receive the record. The dead target never counts as an outstanding
recipient. “All known members applied” is not proof that no unknown or partitioned
members exist. Receipts should survive loss of the initiating node and reconcile
between peers; retirement correctness never depends on receipt availability.

Route the existing `DELETE /api/v1/cluster/nodes/{node_id}` through this same
service so it cannot remain a local-only escape hatch. Keep its `204` response
after durable local application for compatibility and document the asynchronous
cluster propagation; the new endpoint supplies richer progress information.
Repeated deletion of an already-retired ID succeeds. Self/online removal returns
`409`; a never-known, non-retired ID returns `404`.

Add a peer capability such as `membership_retirement_v1`. Roll the reader and
enforcement support to all participating nodes before enabling creation. Refuse
creation while a known non-retired member has unknown or unsupported capability,
including an offline member; the dead target is exempt. After the first
retirement, prevent unsupported nodes from joining. Downgrading a node or
restoring an old backup requires the same membership catch-up gate before normal
cluster service; an obsolete binary cannot be assumed to honor that gate.

This proposal extends the historical centralized membership-authority direction
in [Multi-Node Strategy](multi-node-strategy.md): authenticated administrators may
create permanent removals at any node, and those removals merge monotonically.
It does not decentralize policy changes or define general concurrent re-admission.

## Implementation slices and acceptance tests

Follow [PACE](../PACE.md): one active slice, failing tests first for runtime
changes, then the smallest relevant checks before broader system validation.

1. **Membership core and persistence:** immutable records, union merge, retired
   predicate, SQLite/Turso storage, atomic idempotency, startup filtering, and
   fail-closed load behavior. Test duplicates, concurrent records, clock skew,
   conflicting IDs, and crash/restart between record commit and projection apply.
2. **Distribution and authorization:** apply the shared predicate to all paths
   above, including replica-row backfill, offline grace, late availability, cached
   plans, queued transfers, cleanup, quorum membership, and certificate renewal.
3. **Peer delivery and admission:** immediate forwarding, durable retry/receipts,
   periodic pull, bounded worker isolation, capability gates, and reconnect
   catch-up/quarantine. Test cross-cluster rejection and non-admin creation.
4. **Admin API and UI:** confirmation, audit, compatibility delete, propagation
   display, capacity/data-loss warnings, and repair status. Add API and UI tests.
5. **System validation:** start A/B/C/D, replicate data, kill D, and retire D once
   on A. Require A/B/C to converge without further admin calls and exclude D from
   every plan and replica count. Repeat with C disconnected, A lost after B's
   durable receipt, duplicate/dropped messages, an A–B–C topology without A–C
   connectivity, full restarts, and D returning with its old identity. Also cover
   two-node survivor removal, insufficient surviving replicas/failure domains,
   simultaneous removals, stale backup restoration, and mixed-version rejection.

The feature is complete when a single accepted admin action converges across the
connected supported cluster, remains effective after restarts and reconnection,
cannot be undone by stale membership traffic, and leaves repair or unrecoverable
data deficits visible.

## Source-of-truth implementation files

- [`cluster.rs`](../crates/server-node-sdk/src/cluster.rs): membership, replica
  views, placement snapshots, grace rules, and metadata quorum calculations.
- [`lib.rs`](../crates/server-node-sdk/src/lib.rs): startup/backfill, removal and
  registration APIs, discovery, peer synchronization, authorization, and renewal.
- [`replication.rs`](../crates/server-node-sdk/src/replication.rs): transfer repair
  and execution checks.
- [`storage/mod.rs`](../crates/server-node-sdk/src/storage/mod.rs),
  [`storage/sqlite_impl.rs`](../crates/server-node-sdk/src/storage/sqlite_impl.rs),
  and [`storage/turso_impl.rs`](../crates/server-node-sdk/src/storage/turso_impl.rs):
  metadata persistence abstraction and implementations.
- [`DashboardPage.tsx`](../web/apps/server-admin/src/pages/DashboardPage.tsx) and
  [`server-admin/client.ts`](../web/packages/api/src/server-admin/client.ts):
  existing cluster host display and admin API integration.
- [Node Certificate Renewal Model Decision](node-certificate-renewal-model-decision.md):
  identity authentication versus membership authorization.
