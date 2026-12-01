# Durable sync work

`sync-agent-core::sync_work` owns the operation lifecycle shared by filesystem
adapters. Its SQLite journal lives in adapter-owned profile state, outside the
synced tree. WAL with `synchronous=FULL` persists intent before observations can
advance. A completed side effect and a SQLite commit are separate events:
executors must inspect actual identity and revision before replaying work.
On Windows, SQLite opens the journal through its canonical existing parent and
an extended-length path, including the WAL companions. Profile names and deep
state directories do not impose the legacy 260-character limit on the journal.

Desired remote materialization replaces obsolete work. Local mutation intents
are enqueued separately and are never cancelled merely because a remote snapshot
does not contain their paths. Parent dependencies gate descendants; transient
failures back off, and conflicts stay visible without automatic destructive retry.

Claims and resource leases are transactional. Superseding an in-flight generation
does not release its resource until that execution finishes or its lease expires.
Generation and claim tokens reject stale acknowledgements. Long operations renew
their leases; opening another connection does not steal live work.
Acknowledgements and durable progress checkpoints also verify actual resource
ownership, including when another key acquired an expired resource. Execution
progress is separate from the desired operation payload: retries and orphan
recovery retain it, unchanged planning cannot reset it, and superseding work
starts with fresh progress.
Immutable side-effect intents can instead use `enqueue_once`, which inserts only
missing scoped keys and returns those keys in input order. Existing pending,
running, delayed, conflicted, complete and cancelled rows keep their first
resource, payload, dependencies, progress, ownership and lifecycle fields.
Duplicate batch keys and invalid entries fail atomically; new dependency and
readiness rows commit with the inserted intent. This API performs no maintenance
or pruning, and consumers claim the stored first intent rather than execute a
later enriched proposal. Other mutable scheduling APIs must not be used for its
immutable scope. Deduplication lasts while a key is retained; explicit scheduler
retention can remove terminal history, so replay still requires actual-state
verification rather than an unbounded exactly-once assumption.
`complete_with_observations` can publish guarded namespace/fence observations
across scopes and acknowledge successful work in one transaction. Expected
values compare as JSON values; missing rows and stored JSON null remain distinct.
Duplicate changes and selected malformed proof are errors. Observation mismatch
publishes nothing and returns `ObservationChanged` with ownership/progress still
active: the adapter must re-inspect or finish with Retry/Conflict, rather than
retrying the same publication in a busy loop. SQL failures likewise roll back
all observations and the acknowledgement. Its executor wrapper shares ordinary
lease renewal and releases only its own stale claim after supersession;
Retry/Conflict never publish observation deltas.
Each production profile has one executor process, protected by an exclusive
SQLite ownership-sidecar transaction retained by all of its journal clones.
Its OS lock works on Android as well as desktop platforms and leaves the main
journal available to control connections. After that process exits, the next owner
atomically reclaims orphaned work immediately rather than waiting for the old
lease deadline. Control connections can inspect and authorize work while an
executor is active; they do not execute filesystem or network effects.

Namespace identity, content availability, and local modifications are separate
concepts. A placeholder can satisfy metadata availability while an eager folder
download requires complete contents. CFAPI hydration requests retain their own
deadline-sensitive callback workers.

The folder agent journals remote materialization in `sync-work.sqlite` next to
its baseline. Continuous sync executes at most 64 jobs per pass and retries at
the journal's next eligible deadline without waiting for another remote change.
An empty journal does not add a retry timer. One-shot sync
drains ready work and returns an error if a transfer fails. Pending startup
preservation decisions and local file/subtree fingerprints survive restart;
local changes detected before execution or retry become conflicts instead of
being overwritten by that queued operation. This does not add an atomic
post-transfer write check to the folder agent's existing download executor.
Folder uploads and remote mutations still use their existing path-based runtime;
this integration does not change that protocol to object-ID mutations.

Authoritative snapshots schedule folder work; retry passes only drain persisted
jobs. They never infer deletions from a cached snapshot or replace upload-known
remote state. Unchanged completed jobs retain their original payload, so an
unrelated remote update cannot recreate a local deletion before it is observed.
Each fetch carries its starting local-mutation epoch. Observations overlapping
local mutations defer their changed paths into a forced fresh fetch, including
an unchanged-snapshot delivery. After three consecutive overlaps, local sync
passes and queued keep-local RPCs yield until a current observation arrives.
Failed fetches retain this pause; the event loop keeps its bounded shutdown wait.
This gives remote application a quiet window during continuous local writes
while preserving the guard against intermediate delete/create observations.
An unchanged remote echo is recognized against the persisted synced content
fingerprint (or directory kind) and durably classified as a no-op when scheduled.
Completed work also retains its decision when the same object revision later
gains media, timestamp, or fingerprint metadata. Metadata enrichment alone cannot
reschedule an old revision over a newer local type replacement.
Local edits, deletions and type replacements, including changes after enqueue,
remain for the local executor rather than becoming blocked remote conflicts.
Remote deletion requires prior remote-namespace or synced-baseline evidence.
A delayed deletion echo for an already-absent remote path cannot block a new
local replacement waiting for upload.
A genuinely changed remote child under a missing or replaced local directory
still requires conflict resolution; it cannot recreate that directory over the
user's replacement. Jobs retain and recheck baseline-known parent directories
before execution. A child-only resolution cannot authorize replacing a different
local ancestor; restore that directory before resolving the child.
Steady-state deltas select changed local resources and ancestor context.
Fresh positive descendant evidence also supersedes obsolete ancestor absence jobs
atomically, adding a directory prerequisite before the child can run. Ancestor
absence is never inferred. Removed descendant keys must be included in deletion or kind
change deltas. Baseline subtree checks use literal indexed ranges, and consumed
deletion jobs retire atomically so a later synced recreation gets fresh work.
An unchanged completed revision retains its dependencies as well as its frozen
payload; adding an explicit parent marker cannot replay an old child revision.
If an explicit directory marker disappears while a descendant
still proves an implicit directory, full/restart and marker-only planning retain
the exact old positive directory prerequisite. Pending retries, conflicts,
completion and checkpoints are preserved; neither parent preconditions nor child
dependencies are rewritten to manufacture readiness. Explicit file entries take
precedence over descendant evidence, and absence jobs or unsupported prerequisites
never become fresh directory authority. Implicit evidence uses indexed prefix
probes rather than a snapshot scan for each prior parent.
Successful per-path baselines are persisted incrementally; backed-off work does
not refresh the last-success timestamp or rewrite the whole baseline.
This includes observed implicit parent directories, even when the remote namespace
contains only file keys. Parent rows commit together before a download or a
matching-file job is acknowledged. Startup retains these logical parents without
inventing remote directory markers; later child work rechecks their stored kinds.
Successful recursive removals also retire persisted descendants and hashes.
A downloaded or verified matching file replaces its old baseline subtree in one
transaction; a failure preserves the old baseline, and an unhashed download
cannot inherit old content evidence. Literal indexed ranges preserve unrelated
prefix siblings.

Dependency readiness is normalized into indexed due-work rows. Blocked descendants
and completed rows are absent from the claim index. Terminal history outside the
current desired plan can be pruned while retaining active prerequisites and current
desired completions. Directory preconditions share one tree capture per planning
or execution batch rather than walking the entire root for every directory.
Lease renewal uses one lazy worker shared by journal clones. It sleeps without a
timer when idle and renews through execution and finalization, including the exact
resource still held by superseded work. Registration cleanup runs on errors and
panics. The worker holds a weak journal connection and never retains executor
ownership; command traffic cannot postpone an overdue renewal.
Folder scheduling caches the indexed due timestamp behind a connection change
stamp. Existing shutdown polling detects external choices without decoding work
or querying conflict counts every second. The stamp is captured before the due
query so a concurrent choice cannot be lost; cached timestamps are rebased against
the current clock. Terminal conflicts have no work timer or repeated summary log.
The shared journal also supports indexed reads for exact resources and observation
keys, and reconciliation scoped to explicitly authoritative resources. Such a
partial plan preserves unrelated desired work, conflicts and leases. Moving a job
between resources requires authority over both; cancelling a prerequisite updates
dependent readiness without cancelling those dependent jobs.
One-time jobs can retire successful work in the acknowledgement transaction,
removing its desired membership while retaining normal terminal history. Active
dependents defer retirement so the prerequisite still releases them; failed work
keeps its normal retry or conflict state.

Folder queue conflicts appear in the existing conflict list and resolution API.
An explicit keep-remote choice preserves the local file or directory before the
queued remote operation resumes. Keep-local runs the existing folder transfer or
delete executor for the chosen path. Editing a conflicted path alone never grants
permission to overwrite it. Backends must implement conflict-copy preservation to
support keep-remote; unsupported preservation fails without replacing local bytes.
Local scans retain the previous baseline for paths blocked by remote work, avoiding
upload/delete echoes while resolution is pending. Completed resolution history
does not authorize later changes at that path or hide conflicts detected at a
subsequent startup. Normal scheduling checks terminal
retention at most once per day and retains seven days of historical terminal jobs,
in addition to current desired completions and active prerequisites.

Conflict choices bind to a persisted occurrence proof as well as the full work
contract. Schema 5 assigns a fresh unpredictable proof atomically whenever a claim
finishes in Conflict; cancellation, authorization and completion invalidate it.
Unchanged plans and reopen preserve it, while a later identical conflict receives
a different proof. Upgrades assign legacy conflicts their proof once under the
same transaction that serializes schema migration. Diagnostic reason text does
not authorize work. Conflict proofs are always read fresh; payload-envelope stamps
deliberately ignore ordinary lifecycle changes and cannot cache these proofs.
Both adapters carry the originally listed opaque review token through controls
and replay. The folder CLI accepts `conflicts resolve <path> --review-token <token>`;
JSON and table lists expose the token. The UI carries the token from its listed
card and excludes the proof from rendered details. Missing or stale queued reviews
are rejected even while startup replaces the diagnostic table. Conditional cleanup
preserves newer publications and conflicts still present in the journal. Persisted
CFAPI choices missing an occurrence proof become visible unsupported conflicts;
they never acquire a fresh proof automatically.

Unsupported folder operation payloads retain their original contract, progress,
and dependencies. Selected opaque history is pinned against terminal pruning
without rearming it or expanding partial reconciliation authority. A separate
durable reservation protects the declared resource and raw path hints, including
completed operations. Invalid unbounded paths conservatively reserve the root.
Diagnostics survive replacement of the startup conflict list; unsupported choices
are unavailable in the UI and rejected by the control API against the journal
itself. Healthy disjoint jobs continue, while one-shot runs report incomplete work.
Potentially destructive planning and execution inspect literal indexed descendant
contracts before acting. Ensuring an existing directory reads only exact resources
and ancestor context, keeping ordinary marker updates independent of child history.
Local scans preserve the accepted baseline and hashes for reserved paths.
Windows protection reads and reservations fold case, including Unicode, so a
case-only alias cannot bypass an opaque ancestor or descendant. Journal schema 4
adds an indexed derived resource key, populated once transactionally from existing
resources and maintained by all journal resource writers. These reads return the
original contracts; they do not alter ordinary resource equality, leases or write
authority. Linux path selection remains literal.

CFAPI uses the same journal under its local application-data sync-root state,
scoped by provider instance, registered cluster identity, and normalized remote
prefix. Endpoint labels and same-cluster failover do not select another journal. Startup first
compares actual placeholders with persisted observations and records local
deletions/moves. Existing roots with no journal are seeded from the filesystem;
there is no legacy scheduler switch or compatibility runtime.
New local directories receive durable upload intents before observation advances,
including directories created while startup is fetching its first snapshot.
Restart before the first walk therefore cannot suppress their marker uploads.
Positive provider-child evidence retains ordinary implicit parents without
promoting them to directory markers. Incomplete traversal or uncertain descendant
inspection defers directory authority until a later walk, while independently
verified siblings can progress. Failed inspection preserves the entire prior
kind/binding and never acknowledges a previously unknown path. Gated re-probes
use the current kind; stale marker jobs are cancelled only after gated proof of
absence or a kind mismatch.

Remote materialization is grouped by parent into batches of at most 64 entries.
The worker executes at most eight batches per turn, between five-second local
topology scans. It sleeps until the next eligible job or topology scan; scheduling
and accepted upload receipts wake the same worker without database polling.
External conflict controls are observed within the topology scan interval.
Missing previously observed paths wait for a topology scan so
background population cannot recreate an unobserved user deletion or rename.
Partial batch success is recorded per path before acknowledgement; a failed
first entry does not prevent independent siblings from being attempted.
Missing identities, ambiguous object paths, incomplete directory bindings, and
refused cold-placeholder conflict updates become visible per-path conflicts.
Batch ambiguity remains authoritative when independent entries are retried.
Collision checks revalidate current bindings so stale pre-move inventory cannot
conflict a completed move or mistake a user replacement for the old object.
Uncertain inspection and metadata API failures remain retries, even when the
object ID and revision already match. Idle conflict summaries are emitted only
when the conflict count changes; each actual failed attempt still reports its reason.
An intent arriving after scheduling temporarily blocks matching paths and object
IDs. The batch remains pending and resumes from its persisted plan when that
protection clears, without requiring another remote snapshot.
Implicit parent directories are derived from eligible children. A protected
child deletion cannot recreate its empty implicit branch; explicit directory
marker objects remain independently materializable.

Deletes and moves retain object ID and expected revision. Pending moves
track subsequent local moves by stable ID while their original rename remains
pending; deleting a pending destination becomes a guarded delete of that same
object. Returning to the original path retains the accepted file or directory
baseline even when the resulting rename receipt keeps the original revision.
A complete topology pass enqueues child dependencies before replaying
directory-marker removal. These updates retain the original revision precondition.
Accepted mutations leave revision fences so a snapshot fetched before replay
cannot recreate or revert the old revision. Newer remote restores remain eligible.
The executor never loads or caches permanent fence history at startup. Snapshot
protection, plan filtering, execution, and obsolete-observation checks read only
their current object/revision keys through indexed selections of at most 512
keys. Execution reads again while holding its path gates. Temporary proof data
is bounded by that chunk; action references and protected-ID results scale with
the current input tree, not historical mutations. Malformed selected proof fails
closed; unrelated proof is neither loaded nor decoded.

Fence storage deliberately grows with accepted mutation revisions. There is no
authoritative revision watermark proving that an older snapshot can never
return, so TTL pruning could resurrect a deleted or renamed object. Historical
work-row retention does not expire causal fences.

Upload bytes still use the guarded CFAPI transfer executor; its shared uploader boundary
journals upload intent and accepted receipts before returning success. Receipt
repair is separate durable work and advances only the upload's own source
identity, preserving local bytes that changed during transfer. Newly accepted
object identity is retained even when the file disappears before the first scan.
Directory-marker deletion is nonrecursive and succeeds only when the server's
live namespace has no descendants. A new or unseen child causes a mutation
conflict (HTTP409); children are never swept away by an automatic recursive retry.
Local kind replacements persist removal of the old object and the new upload
before advancing the topology baseline. The replacement waits for guarded child
and marker deletions, then creates a new identity; an unseen child preserves the
local replacement and becomes an explicit conflict. Accepted receipts for the
old kind remain deletion evidence and cannot bind its identity onto the new kind.
Provider threads serialize each path through the entire close-upload finalizer,
including its receipt, snapshot and USN checks. Receipt repair waits for that
boundary and re-inspects identity before writing; it cannot invalidate a USN
captured by the callback. These gates do not block user writes, which remain
protected by the snapshot/USN checks.
Upload cancellation treats a completed topology scan as a candidate list only:
it rechecks absence under that same path gate before changing the journal.
Files or markers created after the scan retain their queued/running upload, and
unknown metadata errors retain the intent. Missing paths and old descendants
whose parent became a file remain cancellable.

CFAPI persists observation deltas rather than rewriting the whole tree. Negative
directory attribute hints are verified with metadata-only placeholder inspection;
a cold placeholder is never treated as an ordinary upload merely because cached
enumeration attributes omit its placeholder flag. Existing status surfaces show
pending work and conflicts instead of announcing completion after scheduling.
`berrykeep-os-integration conflicts list --root-path C:/path/to/root` reads
persisted operation reasons using the registered cluster/profile identity.
It does not acquire executor ownership or execute sync effects. Materialization
batches identify the actual conflicting paths; healthy siblings stay out of the
list. Terminal upload conflicts retain their typed reason and require explicit
resolution; changing the local file's length does not authorize a stale CAS retry.
For a bound file upload or local namespace conflict, the list includes a review
token. The explicit
control is `berrykeep-os-integration conflicts resolve --root-path C:/path/to/root
--path relative/file.txt --strategy keep-local --review-token TOKEN`. It queues a
decision for the provider executor; the control connection never runs effects.
A changed reviewed payload requires a fresh token. The executor requires the
same object and fully available local bytes, freezes the current remote head in
the durable job, then repairs only identity metadata before authorizing upload.
Replay retains that frozen head, so a later remote edit still causes a CAS
conflict. Both the reviewed revision and the accepted upload's source revision
remain fenced against stale snapshots. Cold, missing, replaced, or moved targets
remain explicit conflicts without hydration. A local delete choice requires a
complete topology scan proving that the same object has not been restored
elsewhere; its guarded child dependencies remain intact. A local rename choice
requires the same object at the reviewed destination and complete file bytes.
The namespace CAS receipt is checkpointed before identity repair, and local file
contents stay dirty until a separate upload succeeds against that receipt's
revision. An interrupted rename without a provable receipt becomes a visible
content conflict; a new explicit review can authorize the current target head.
Cold/partial file renames retain their conflict until safe remote metadata
handling is available. Directory rename choices currently support empty markers;
nonempty directories remain explicit conflicts pending scoped descendant
metadata and choices. A marker that gains a child before execution is checked
again and remains conflicted. Other operation kinds and `keep-remote` remain rejected
rather than clearing work.
This adds a metadata probe per visited entry intentionally: file size, timestamps
and previous classification cannot prove that a zero-length file has not become
a placeholder. Probe failures defer that entry with an observable diagnostic;
only known ordinary-file errors, or INVALID_FUNCTION with an independently
proven unregistered root and negative attribute hint, permit ordinary-file work.

The staged provider-origin foundation exposes metadata-only physical source
proofs and an error-aware inventory. Capture reads the volume/file identity and
placeholder identity through the same attributes-only handle, without reading
file bytes. Binding revalidation compares physical identity, object, provider,
path, revision and kind; hydration, size, dirty counters and optional metadata
enrichment are separate observations. Successful revalidation is neither a clean
content proof nor exclusion of concurrent user writes. Relative-path validation
is lexical; intermediate junctions require a separate root/ancestry containment
proof before any effect. Effect execution must inspect fresh state under its
eventual exclusive handle. Partial or unknown
cache state is never promoted to verified content by this API.
Inventory traversal, metadata and identity decode errors fail the whole scan;
duplicate object IDs remain ambiguous and ordinary paths remain collision
evidence. A completed scan is not an atomic filesystem snapshot. This read-only
foundation feeds the staged durable file executor described below. Full snapshot
planning and replacement of the direct provider reconciliation caller remain a
later integration step; no alternate runtime mode is introduced.

The read-only namespace path guard walks both absolute root ancestry and relative
source/target parents one component at a time from retained native directory
handles. It rejects junctions, symlinks and unknown reparses, and allows the Cloud
tag family. Directory traversal access makes write/delete sharing exclusions
effective; attributes-only ancestor handles did not pin an empty directory in
native tests. Source acquisition requests DELETE and READ_ATTRIBUTES, never
FILE_READ_DATA. Native regressions cover physical replacement, target collisions,
same-physical case aliases, sharing retries, junction redirects and attempted
in-place reparse mutation blocked until guard release. Production AlwaysFull
population can represent bound directories with tag zero; native directory
coverage uses that state and Cloud-family tag acceptance is separately unit
tested. A physical destination alias is not deletion authority.
This capability does not create missing target parents or mutate namespaces.
Future effects require checkpointed parent creation/physical origin evidence and
native-tested non-replacing operations under suitable held capabilities, without
reopening mutation paths through absolute strings. Readers can still hydrate the
source, so acquisition counters do not drain or freeze FETCH_DATA. Target-revision
rebinding must coordinate active transfers and prevent new incompatible reads;
the read-only guard alone is not content or mutation authorization.

The staged namespace planner is pure: it accepts a complete inventory, explicit
expected source revisions, resolved object facts and selected local-intent/causal
protections. Missing snapshots and `NotFound` never become deletion authority;
removal requires a positive tombstone with the matching predecessor. It preserves
ambiguous identities, local namespace divergence, dirty/partial data and occupied
destinations. Files with complete resident bytes require later content
verification; a cold capture does not excuse checking newly hydrated bytes.
Directory placement/removal waits for its child effects, and empty source cleanup
is a separate dependent operation so a transient cleanup failure can retain its
own retry. Unhandled children block cleanup. Case-only directory moves remain
conflicted pending scoped descendant identity repair; case-only file moves have
no directory cleanup. Operation keys use physical/namespace/target identity,
excluding cache counters and optional metadata. Protected-path ancestor/range and
direct-child indexes avoid scanning every protection or the whole tree per
directory. These candidates still require fresh exclusive-handle containment,
identity, collision, content and emptiness checks; the planner neither journals
nor executes them, and the existing runtime is not switched in this slice.
Verifying cached bytes against the source revision does not prove they match a
different target revision: execution also needs exact target metadata and safe
cache invalidation/rebinding before advertising target-revision content.
Executor integration must insert an immutable intent only if its operation key
is absent, preserving the first frozen payload and progress on later plans.
Ordinary queue upserts are unsuitable: observed cache/content-check enrichment
can change the candidate payload while its causal operation key stays the same.

The executable namespace-delete executor uses the `cfapi-remote-namespace` scope and
`enqueue_once`. Its production recovery/drain is wired before local absence and
rename inference, and into existing work status/deadline processing. The planner
caller is staged: snapshot reconciliation does not yet enqueue these candidates.
Native tests enqueue real planned file and empty-directory jobs and replay them
across executor reopens. Full planner integration and final caller cutover remain
outstanding.

Cold/empty deletion requires a fresh clean file under an exclusive metadata
source handle and retained read-only ancestry capabilities; that path never opens
file content. Clean resident files require the additional verification below.
Partial, modified or independently rebound files remain conflicts.
Actual handle-derived root-relative spelling must still match the
frozen source, including ancestor and case-only local moves. Queued, active and
finalizing FETCH_DATA hold per-root/file-ID admissions; deletion obtains a
nonblocking exclusion, and new callback ingress fails promptly while excluded.
Rejected worker submissions retain admission through failure publication. The
exclusive source also excludes ordinary file readers. Existing native sharing
errors retain a retry deadline without requiring another remote event.

Warm-file deletion freezes the source revision's in-sync fingerprint from its
held identity. It must agree with the remote fingerprint on that same bound
object/revision; a missing baseline, a target revision's fingerprint or a generic
content hash cannot authorize deletion. The final exclusive readable handle
streams through the shared fingerprinting reader and compares every logical
byte to this frozen R1 proof, including non-cluster-aligned EOF sizes.

Attribute hints can hide Cloud Files state and return `NO_STATES` even after a
successful full native hydration. Successful placeholder info plus complete
`ONDISK` and `VALIDATED` ranges can establish availability in that specific case;
counters alone cannot. Actual `PARTIAL`/invalid flags and incomplete ranges keep
their conservative classification. Clearly cold/incomplete entries avoid these
additional range queries. Execution independently checks both range sets and
clean state before its first data read.

The readable capability is acquired with an explicit handoff. A metadata-only
physical-ID pin and a documented `CreateFile` named pin are established while the
original metadata handle and ancestry remain protected. After releasing the old
source handle, `ReOpenFile` opens the pinned object with read/delete rights and
exclusive sharing. Exact physical identity, actual spelling, provider, source
revision, fingerprints and readiness are checked again before hashing. There is
no claim of continuous source exclusivity across that gap. A data pathname open
can recall a replacement before validation; native tests demonstrate that hazard
and verify the object-based reopen keeps a cold replacement at zero residency
with zero hydration calls. A by-ID data handle could verify bytes but could not
unlink its named link on NTFS, so it is not used as the deletion capability.

The verified readable handle remains exclusive through native disposition and
close, which commits unlinking. Its ancestry capability and FETCH exclusion
remain held through positive receipt, atomic observation publication and RAM
refresh. Partial/dirty data, concurrent moves, replacements, sharing failures,
changed fingerprints and falsely clean same-size edits preserve the source.
Warm moves with changed content, automatic cache eviction and automatic pinning
remain separate work.

Confirmed empty-directory deletion uses a dedicated exclusive, no-follow
directory capability. `FILE_DIRECTORY_FILE` constrains listing access to a
directory before it is opened. The executor checks the fresh clean binding and
enumerates that held handle, skipping only `.` and `..`. It never opens children
or removes them recursively. A child can arrive after enumeration even while
the directory handle remains held, so the native nonrecursive disposition is
the final emptiness check; a new child leaves a visible conflict and its contents
intact. Dirty directories, ordinary replacements, case moves and redirecting
reparses remain preserved. The same Prepared/Deleted receipt and atomic
observation protocol applies to these directory jobs.

Only directory-delete candidates without dependencies are executable in this
stage. One tagged namespace queue now compiles semantic dependencies into exact
issued occurrence keys in one immutable enqueue batch. Unsupported directory
contracts are deferred individually while independent child work remains
executable. Nonempty directory integration, parent creation and directory moves
remain later steps.

Before the native delete disposition, the executor checkpoints the source proof.
It closes the source while ancestry remains held, then checkpoints a positive
deletion receipt. Exact namespace removal, source-revision fence and job completion
publish atomically. Neither current local intents nor existing source fences can
be bypassed by an older queued candidate. Baseline scans retain active origin
reservations; atomic publication alone retires their source observation. A newer
independent durable observation survives both publication CAS failure and later
monitor scans. Malformed payload/progress becomes a visible conflict; an unknown
origin reservation conservatively defers namespace work rather than disappearing.

A namespace-delete pass executes at most 64 jobs. Active-origin protection is read once for the
pass, and a complete error-aware recovery inventory is acquired lazily once when
a checkpointed source is missing. Physical identities of ordinary entries are
retained too. A source found at another path, a replacement, incomplete traversal,
or ambiguous physical absence cannot publish a deletion fence. Positive receipt
replay can publish without another snapshot, but never unlinks a present path
again. If the process stops after filesystem deletion and before recording its
positive receipt, the intent can remain conflicted: native NTFS file-ID lookup can
return `STATUS_INVALID_PARAMETER` for a deleted ID, which is not treated as proof
of absence. This explicit ambiguity preserves local move provenance. It does not
claim a cross-filesystem/SQLite power-loss transaction.

Unsupported CFAPI journal payloads are isolated per row. Valid JSON with an
unsupported adapter schema becomes Conflict through its exact owned lease;
payload, progress, resource and dependencies remain intact. Ready malformed rows
can be quarantined without filesystem/network effects, at most 64 per scope per
turn. A dependency-blocked Pending row or live Running row also appears in conflict
listing as an unsupported diagnostic without a resolution token; listing never
steals its lease. Raw SQLite/JSON corruption repair is outside this contract.

Read-side partitioning preserves unknown rows rather than dropping their
authority. Reservations include validated path hints (including externally tagged
variants), trusted key/resource identities, and current baseline/inventory aliases.
Windows path comparisons use the same canonical convention as provider path gates.
Related paths and known identities remain protected from inferred mutation,
receipt replay, materialization, upload and explicit-choice execution. Unknown
receipts cannot publish fences or advance identities; both changed and removed
scan observations remain reserved. A reservation with no bounded in-root evidence
defers namespace work conservatively. Proven-disjoint healthy work still proceeds.

Canonical-path and object-ID baseline indices are maintained under the existing
baseline mutex on every insert, replacement, extension and removal. Read-only
map access cannot bypass this maintenance. Protection expansion selects relevant
bindings without scanning unrelated baseline entries or overlapping the baseline
and physical inventory locks.

Schema classification is cached separately from authority. Scope envelope stamps
change for actual payload/resource/dependency or explicit membership changes,
including reactivation, but not leases, renewals, progress or ordinary completion.
The shared connection publishes its local epoch after commit while its mutex is
still held. A bounded local changed-key log supports exact-key incremental
classification: at most 64 events, 2,048 keys and 128 KiB of key bytes are retained;
an event exceeding 1,024 keys or 64 KiB becomes an explicit full-refresh boundary.
External control commits and unavailable history also require a full refresh.
Before/after stamps protect classification reads from concurrent commits.

Only unsupported candidates are cached. Every use freshly selects their active
exact-key envelopes and checks the complete stored work; current binding expansion
is separate. This avoids re-reading healthy siblings sharing a grouped resource.
Large pending placeholder queues, growing upload intents and accepted receipt
backlogs therefore do not force complete schema reclassification on each file or
batch. Valid receipts retain their existing accepted-baseline/CAS and repair
checks rather than becoming a new global namespace reservation set.

Each CFAPI monitor observation shares a lazy root-registration probe across its
enumeration, startup upload staging and gated entry rechecks. Source inventories
likewise use one context per complete walk; standalone captures create a fresh
context. Registered, unregistered and unknown/error results are retained only
within that observation. Every eligible file still receives a metadata-only
CFAPI placeholder probe, including negative attribute hints and formerly ordinary
files; this context caches no per-file classification or content eligibility.
Materialization borrows a supplied object-path inventory instead of cloning the
entire tree for each bounded batch, and scans an owned fallback only when needed.

FETCH_DATA hydration requires the callback's bound provider, stable object ID,
revision and canonical relative path. Under its existing namespace admission,
attribute-only held root/source handles verify volume, root/file IDs, current
placeholder binding and exact actual path spelling/containment. Known DOS,
volume-relative and NT-device name representations are compared to those held
handles. Unbound, malformed or stale callbacks fail for reconciliation; the
runtime path map cannot supply substitute hydration authority. The provider
requests `CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH` so the platform
supplies the path needed for that validation. The metadata proof
does not require clean/in-sync state, read content, or request hydration itself.
Metadata handles remain held during transfer; namespace admissions survive through
transfer/failure finalization.

Full and ranged server hydration select both stable object ID and exact revision
on HEAD and GET. Staged full downloads and the range cache isolate object IDs as
well as versions: a replacement object at the same path with an explicitly reused
revision cannot inherit bytes from the previous object. Existing range alignment,
cached overlap, cancellation and zero-range behavior remain in the separate
deadline-driven hydration path.

The staged durable namespace executor also accepts immutable same-parent file
moves, including case-only names. Its enqueue input must contain exactly matching
object/revision target metadata with a known logical size; required identity
fields must round-trip within the CFAPI identity limit before any rename. This
executor supports clean cold/empty files and the same-content warm case below,
with existing destination parents. Modified/partial source bytes remain conflicts.
Directory moves and
production snapshot-planner cutover follow
separately; the production planner does not enqueue these staged file jobs yet.
Each origin scope drains at most 64 jobs per worker turn.

The move protocol checkpoints Prepared, a positive Renamed receipt, and a Bound
receipt after repairing target identity/size and restoring InSync. A native
nonreplacing simple-leaf rename uses the exclusive source handle while strong
read-shared ancestry handles prevent replacement/reparse mutation. It never
removes a same-physical destination alias. Source FETCH admission is excluded
through filesystem work, atomic observation publication, and RAM/inventory
updates; ordinary readers/sharing failures retain an independently retryable job.
Success has no fallible database read between commit and RAM publication.

Same-parent warm moves freeze the source R1 fingerprint from its exact held
identity. The in-sync and source-remote fingerprints must agree, and the frozen
target R2 snapshot must declare that same fingerprint and exact logical size.
Version strings may differ. Missing/changed content certificates or wrong sizes
are refused before any rename. Selected baseline observations are copied under
their mutex, then released before path-gated source capture.

Resident bytes use the verified original-object reopen described above, retaining
move metadata rights as well as read/delete rights. That same exclusive handle
hashes, renames and installs R2 metadata without `DEHYDRATE`; inode, resident
ranges, current pin preference and per-file AlwaysFull policy remain intact. If
the file becomes clean cold while queued or after a positive receipt, fresh cache
mode selects an empty-cache
same-content rebind instead. It does not force hydration, recreate bytes, or
request dehydration against a pinned policy. The frozen R1 certificate is still
checked before the move and on replay. Dirty/partial or independently rebound
sources remain preserved.

Positive Renamed recovery may accept the metadata-only NotInSync state caused by
that rename, but never clears it to manufacture proof: the exact original inode,
authorized R1/R2 binding and complete resident bytes are reverified and hashed
before cache-preserving metadata repair. Already-bound R2 recovery checks the
represented target identity. Reopened edits/replacements and missing positive
receipts remain conflicts. Native tests cover pinned/unpinned and case-only
names, exact target metadata with zero fetches, AlwaysFull dehydration refusal
without changing unpinned preference, cache eviction across replay,
false-clean edits, and immutable three-leg same-revision occurrences. Warm
cross-directory copies and changed-content target invalidation are not implemented
by this same-parent path.

Verified same-content cross-directory moves use the original inode. Copying to a
new inode cannot currently prove transfer of the hidden per-file AlwaysFull
setting: documented CFAPI metadata exposes pin state but no getter for that
override. Ordinary cross-parent rename under the strong directory guards fails
with sharing violation 32, including the tested extended and full-path forms.

The bounded cross-directory executor therefore creates a separate, named directory
anchor with an atomic immutable-key/nonce EA. Its exclusive handle and exact
physical/name proof keep the target parent nonempty. Only that target parent
temporarily permits write sharing, while continuing to deny delete sharing; the
other ancestors and source remain strongly held. Native tests verify that
file/directory replacement (including POSIX forms), hardlinks, renaming and
deleting cannot remove the directory anchor, and both reparse-set APIs refuse the
nonempty parent. This also holds after another caller reverts a bound cloud
directory to ordinary form. A nonreplacing extended rename suppresses pin-state
inheritance and preserves the original inode, resident bytes and AlwaysFull
policy. The exact R1/R2 fingerprint/size checks, held verification and
cache-preserving metadata repair described above still apply.

Intent freezes the anchor name/nonce before creation. Progress records the parent
and anchor physical IDs, then separate positive rename, binding and anchor-delete
receipts. Recovery after rename acquires a strong target parent directly; it does
not reopen a write-sharing window through the moved source's ancestry. Before
cleanup the parent is strengthened again. Cleanup uses the still-held exact
anchor handle and a nonrecursive kernel delete; any late user child is preserved.
The positive cleanup receipt precedes atomic namespace/occurrence/fence publication.
Missing receipts remain visible ambiguity. Moved EA-owned anchor directories and
their descendants remain reserved by active key/nonce, including unknown retained
job schemas; a filename prefix never authorizes suppression or deletion.

Existing target parents may also be a source ancestor or the sync root. A single
physical-identity-indexed parent set owns each ancestor once, with stable root,
source-parent and target-parent selectors. Only the target parent changes sharing;
every ancestry-dependent source check validates its live exact owned anchor.
Each sharing transition opens the held actual directory name while the old handle
and protected resolution chain remain live, checks the new physical identity and
exact name, then replaces that one owner. Re-strengthening precedes anchor cleanup.
Directory effects and final production planner cutover remain subsequent work.
Native coverage includes all three source pin preferences, opposite directory
parent policies, actual AlwaysFull on/off behavior,
nonaligned multichunk files, cache eviction, restart/effect gaps, user collisions,
source/target/anchor replacements, independent observations and repeated same-
revision move occurrences with immutable completed history.

Receipt recovery verifies the exact physical target and old/new authorized
binding. Reappeared source names (including dangling reparses), moved/replaced
targets and conflicting local content remain preserved. A crash after rename but
before its positive receipt is explicitly ambiguous and retains a visible
conflict. Atomic completion compares source/target baseline observations and the
previous provider-namespace completion cursor, then publishes the new target occurrence,
source removal and causal source-revision fence together. Occurrences distinguish
same-inode, same-revision A-to-B-to-A-to-B loops without rewriting old checkpoints.
Move-origin fences permit only the exact currently accepted target placement;
local-mutation fences remain absolute. Proof lookups stay batched by selected
current keys, and causal history is retained on disk until a safe authoritative
retirement protocol exists. Baseline and inventory RAM mutexes never overlap
during materialization or namespace publication.

Cross-directory cold/empty-file moves use an owned staging inode in the existing
target parent. `NtCreateFile(FILE_CREATE)` installs its origin EA atomically with
creation. The EA carries the immutable journal key and nonce; recovery additionally
requires its frozen physical identity once checkpointed. Names or prefixes alone
never establish ownership. Exact stage paths join both known and unsupported-row
reservations. A moved ordinary stage is also deferred by a metadata-only EA lookup
and an indexed, fresh active-job lookup, including when that envelope is unsupported;
completed jobs do not block later local uploads.

Progress records Creating, Created, Ready, Published and SourceDeleted. Newly
created targets receive their own FETCH exclusion before conversion or binding;
both admissions and strong ancestry capabilities remain through publication.
Created recovery permits the owned, empty intermediate left between conversion
and sizing. Ready requires the exact clean cold binding/size and never clears a
later dirty flag. Nonreplacing same-parent staging publication can recover an
equivalent target only with the nonce, checkpointed inode and exact target binding.
Source cleanup uses the original exclusive handle, retains its ancestry after
unlink, and checkpoints a positive receipt before atomic completion. Replayed
cleanup checks a complete inventory for moved-source counterevidence while allowing
only its exact authorized new target to share the object ID.

A missing pre-checkpoint stage or missing source without a cleanup receipt stays
an explicit ambiguity; it cannot create a second inode or retire local provenance.
Unrelated destinations, replacement/dangling paths and modified/nonempty stages
are preserved. Pre-effect sharing failures retry independently of new snapshots.
Native tests cover conversion-before-sizing recovery, every creation/publication/
cleanup boundary, independent nonce/inode proofs, source and target FETCH gates,
collisions, reparse redirection, moved-stage upload suppression and zero-size files.

The staged namespace compiler returns accepted current contracts and explicit
per-effect refusals containing the original effect, reason, paths and object IDs.
Preparation failures (including missing exact metadata, unsupported topology and
sharing failures) do not discard healthy siblings. Missing/cyclic/unissuable
prerequisites defer dependents without dropping edges or manufacturing completed
work. Existing current contracts retain their full original payload, dependencies,
nonces, checkpoints and lifecycle before metadata is recaptured.

A completion cursor records the last provider-namespace result, including explicit
Present/Absent and the publishing work key; it is not a universal current-location
observation. A retained completed result is usable only while its complete result
proof still matches the current accepted target baseline and the original source
baseline is absent. A later accepted local return vetoes that shortcut; pruned
work never becomes historical completion authority. Absent cursors never exempt
absolute local-mutation/deletion fences.

Refusals are durable diagnostic context, not executable intent or permission to
modify files. Diagnostic records and their derived path-owner index publish in
one observation CAS transaction. Selected indexed path/ID checks reserve them
against upload, materialization, local inference, receipt repair and explicit
choice execution; active accepted child effects still execute their own frozen
contracts below a deferred parent. Startup rebuilds the derived index, and unknown
context reserves the root. Partial/unavailable/ambiguous lookups retain earlier
reservations. Only a unique validated positive lookup can retire corresponding
obsolete context; unresolved context keeps the staged caller's replan flag set.
The existing CLI still uses the pre-cutover planner caller; final production
cutover and directory graph execution remain subsequent steps.

Delete execution snapshots only selected baseline observations before native
capability acquisition and hashing. It retains path/FETCH/ancestry capabilities
through atomic acknowledgement and selected RAM publication without holding the
global baseline mutex during a long byte read. Unrelated accepted uploads can
publish concurrently; an independent same-path observation wins the final CAS and
remains durable and in RAM.
