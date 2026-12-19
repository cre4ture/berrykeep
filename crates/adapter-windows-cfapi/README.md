# BerryKeep Windows CFAPI Adapter

This crate contains the Windows Cloud Files (`CFAPI`) adapter used by `berrykeep-os-integration`.

It is responsible for:

- registering and serving a BerryKeep sync root on Windows
- materializing remote namespace entries as local placeholders
- hydrating placeholder file ranges on demand
- observing local changes and syncing them back to the server
- preserving metadata-only operations where the platform and backend allow it

## Behavioral Notes

When registering the same account at a new path, the adapter reuses the sole
owned Explorer registration ID if its previous directory is missing. It does
not automatically relocate an existing directory or choose between multiple
different registrations; explicitly unregister the old paths first. An exact
account/path match remains preferred over stale registrations at other paths.
Without an exact owned match, shared or unverifiable ownership blocks new
registration and relocation, even when another owned path has disappeared.
Failure to resolve a safe Explorer ID is fatal even when refreshing an existing
CFAPI root; a shell metadata write failure remains a warning for an already
registered root.

### Remove abandoned test registrations

Ordinary provider shutdown preserves the sync root for reconnect. Explicit
`unregister` removes the Explorer shell registration. Test fixtures retain the
registration ID so cleanup can still run if the directory has already gone.

For a missing production root, explicitly provide the original account ID and
registered path (the same arguments used for registration). This also supports
a detached or unavailable drive/share when Windows reports an availability
error. Without access to the volume, the path must match the stored absolute
spelling (ordinary and verbatim drive/UNC paths are supported); the adapter
cannot resolve aliases on an offline volume. Access-denied and other unexpected
errors are not treated as missing. All registrations with matching account,
sole current-user ownership and exact path are removed, including duplicate
legacy IDs. No files are removed. If a root has moved and its current directory
still has a verified BerryKeep CFAPI identity, an unregister without
`--sync-root-id` can detach that directory without removing shell registrations
at different paths. Review the reported old paths and explicitly unregister
them if appropriate; shared or unverifiable ownership still blocks this fallback.
An explicit account/path mismatch reports the registered paths and does not
remove a different root. Account matching is ASCII case-insensitive, consistent
with Explorer registration lookup. When the directory still exists but the
CFAPI identity is already absent, unregister without an account warns that
Explorer cleanup cannot be verified; repeat with the original account ID:

```powershell
berrykeep-os-integration unregister --root-path 'C:\MySync' --sync-root-id 'my-account'
```

After stopping **all** CFAPI test runs, preview old test registrations using the
Windows OS integration executable:

```powershell
berrykeep-os-integration cleanup-orphaned-roots --dry-run
berrykeep-os-integration cleanup-orphaned-roots --apply
```

The default is a dry run. The cleanup only considers recognized BerryKeep and
legacy Ironmesh test IDs whose sole registered path belongs to the current user,
matches a known test directory layout (including the managed CFAPI cluster
workload) under the user's local or configured Temp directory, and no longer
exists. The Temp directory itself must remain accessible at discovery and when
checking a candidate; an unavailable or detached Temp volume is not evidence of
an orphan. It uses the Windows shell API, never deletes files or
registry keys directly, and checks that each removed registration disappears.
Unknown IDs, live directories and production roots are intentionally excluded.
Review failures manually; do not remove arbitrary registrations by provider name.
Native Windows PowerShell 5.1 is used for registry discovery because missing
directories cannot reliably be opened as WinRT storage folders.

### Recover incomplete or shared Explorer registrations

If registration or unregister reports that the ownership path cannot be
verified or that a registration is shared by multiple users, the adapter
intentionally leaves that entry unchanged. The SID encoded in a legacy ID
is not proof of ownership. Independently verified registrations for the same
account can still be selected. Neither orphan cleanup nor re-registration is
a safe way to repair an entry with unknown ownership.

For manual recovery, stop the BerryKeep clients and test runs first. In
Windows PowerShell 5.1, inspect the exact registration ID and its ownership
values (read-only):

```powershell
$account = 'my-account' # replace with the actual account ID
$manager = 'HKLM:\SOFTWARE\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager'
Get-ChildItem -LiteralPath $manager -ErrorAction Stop | Where-Object {
    $_.PSChildName.StartsWith('BerryKeep!', [StringComparison]::OrdinalIgnoreCase) -and
    $_.PSChildName.EndsWith("!$account", [StringComparison]::OrdinalIgnoreCase)
} | Select-Object -ExpandProperty PSChildName

$id = 'BerryKeep!S-1-...!my-account' # replace with the exact inspected ID
$key = Join-Path $manager $id
Get-Item -LiteralPath $key -ErrorAction Stop
$usersKey = Join-Path $key 'UserSyncRoots'
if (Test-Path -LiteralPath $usersKey -ErrorAction Stop) {
    $users = Get-Item -LiteralPath $usersKey -ErrorAction Stop
    try { $users.GetValueNames() | ForEach-Object { "${_}: $($users.GetValue($_))" } }
    finally { $users.Close() }
}
```

An absent or empty ownership list does not prove an entry is abandoned.
Have the machine administrator verify the exact ID against the original
root/account, confirm there is no active CFAPI root or other user's
registration depending on it, and back up the affected data before proceeding.
If another user's value exists, coordinate recovery with that user instead;
do not remove a shared key. If ownership or inactivity cannot be established,
stop and seek Windows/provider support.

Only after that independent verification, the administrator can remove the
specific abandoned Explorer registration with no ownership values via the
Windows shell API (not by deleting registry keys). Recheck that no ownership
values appeared since inspection, then verify the result:

```powershell
if (-not (Test-Path -LiteralPath $key -ErrorAction Stop)) { throw 'Registration no longer exists' }
if (Test-Path -LiteralPath $usersKey -ErrorAction Stop) {
    $users = Get-Item -LiteralPath $usersKey -ErrorAction Stop
    try {
        if ($users.GetValueNames().Count -ne 0) { throw 'Ownership values exist; stop manual cleanup' }
    } finally { $users.Close() }
}
$null = [Windows.Storage.Provider.StorageProviderSyncRootManager,Windows.Storage.Provider,ContentType=WindowsRuntime]
[Windows.Storage.Provider.StorageProviderSyncRootManager]::Unregister($id)
Test-Path -LiteralPath $key -ErrorAction Stop
```

The final check must return `False`; if unregister fails or the key remains,
do not force-delete it. Escalate to Windows/provider support. After successful
cleanup, retry normal registration at the intended root.

### Temporary test directories

Ordinary sync-agent test fixtures now own their temporary directory with a
scope guard. The directory is removed even if a test unwinds after a panic.
A forced process termination cannot execute a Rust destructor. For older
fixtures and interruptions, use the separate Windows maintenance command:

```powershell
berrykeep-os-integration cleanup-orphaned-temp --dry-run
berrykeep-os-integration cleanup-orphaned-temp --apply
```

Stop all BerryKeep and legacy Ironmesh clients, adapters, builds and tests
before applying the cleanup. It defaults to preview, accepts only exact known
test directory names (including historical durable-work test fixtures), and
requires the directory and its descendants to be at least 24 hours old.
PID-bearing names are excluded while that PID is alive. Registered sync-root
paths and their ancestors/descendants are excluded across providers and users;
a registry read or path-resolution failure prevents cleanup. Registry discovery
may require an elevated PowerShell session; if access is still denied, review
the leftovers manually rather than weakening the filter. Reparse points,
unknown names and trees containing any files (including SQLite state) are
preserved. Deletion is non-recursive and will fail if another process creates
a file before removal. The command does not unregister anything. Use
`cleanup-orphaned-roots` separately for Explorer registrations.

### Placeholder Hydration

- Files are created as cloud placeholders and hydrate on demand when Windows requests file data.
- The adapter does not hydrate placeholders eagerly during normal sync-root registration.
- Fetch callbacks copy their arguments and enqueue the download work; they do not hold the CFAPI callback thread while network I/O runs.

### Object Identity And Concurrency

The adapter follows one identity model throughout snapshot polling, placeholder metadata, reconciliation, and remote mutations:

- `object_id` answers which object is being synchronized and remains stable across content changes and moves.
- `revision` answers which version is being observed and is sent as `expected_revision` for compare-and-swap protection.
- `path` answers where the object currently appears and can change independently of its identity.

Remote placeholders store all three values in their CFAPI FileIdentity. Upload, rename, and delete operations for existing files use `{object_id, expected_revision}` and never fall back to a path-only mutation after a conflict. A replacement created at the same path therefore receives a different `object_id`, while a rename keeps the original one.

Snapshot absence alone is not treated as a tombstone. A local placeholder is removed only after deletion of its `object_id` is confirmed and its stored revision still matches the predecessor revision. Likewise, remote moves are applied only to a clean placeholder with the same object ID and expected predecessor revision. Dirty or ambiguous local state is preserved as a conflict.

Version-2 placeholder identities without `object_id` remain readable. Reconciliation upgrades one only when the current remote entry has an object ID and exactly matches both its path and revision; otherwise it is preserved for conservative reconciliation.

### Manual Hydration Cancel For Testing

- The adapter now exposes a manual cancel path for a currently running hydration.
- This is mainly intended for debugging and test scenarios where a large placeholder hydration was triggered accidentally and you want to stop it without waiting for the full download to finish.
- The running `berrykeep-os-integration serve` process publishes active-hydration markers under `%LocalAppData%\BerryKeep\sync-roots\...` while a file fetch is in flight.
- A cancel request can be issued either:
  - through the packaged Explorer Cloud Files context menu verb `Cancel Hydration`
  - or directly through `berrykeep-os-integration cancel-hydration --root-path <sync-root> --path <relative-or-absolute-path>`
- The cancel request is best-effort and only applies to hydrations that are active at the moment of the request.
- The backend cancellation signal is threaded into the download path, so a large in-flight ranged download can stop mid-transfer instead of waiting for the full object to complete.

What this does not do:

- it does not prevent Explorer from deciding to hydrate in the first place
- it does not replace Explorer's copy behavior with a provider-owned remote copy primitive
- it does not retroactively undo bytes that were already transferred before the cancel request arrived

### Rename And Move Within The Same Sync Root

- Local file rename or move inside the same sync root is a remote metadata operation only when the destination carries the same placeholder `object_id` as the source.
- The monitor detects this in [`src/monitor.rs`](./src/monitor.rs) and calls the uploader's `rename_object(object_id, expected_revision, to_path)` hook. A rejected or ambiguous rename is kept as a conflict; it never falls back to upload-plus-delete.
- The live implementation maps that directly to the object-ID server API in [`src/live.rs`](./src/live.rs).
- The server-side rename keeps the remote object identity and only updates namespace metadata in [`../server-node-sdk/src/storage.rs`](../server-node-sdk/src/storage.rs).
- A same-sync-root move and a same-directory rename therefore use the same stable-identity mutation.

What is verified today:

- dehydrated in-sync file rename preserves remote object identity
- hydrated in-sync file rename preserves remote object identity
- empty folder rename updates the remote namespace without recreating content
- cross-directory file move inside the same sync root is expected to behave the same way, but is not called out by a separate system test in the current suite

See the Windows system tests:

- [`tests/system-tests/src/cfapi_monitor_test.rs`](../../tests/system-tests/src/cfapi_monitor_test.rs)
  `test_cfapi_dehydrated_in_sync_file_rename_preserves_remote_object_identity`
- [`tests/system-tests/src/cfapi_monitor_test.rs`](../../tests/system-tests/src/cfapi_monitor_test.rs)
  `test_cfapi_hydrated_in_sync_file_rename_preserves_remote_object_identity`
- [`tests/system-tests/src/cfapi_monitor_test.rs`](../../tests/system-tests/src/cfapi_monitor_test.rs)
  `test_cfapi_local_empty_folder_rename_updates_remote_namespace`

### Copy Within The Same Sync Root

Current limitation:

- A normal Explorer file copy of a dehydrated placeholder is not currently delegated to BerryKeep as a remote metadata-only copy.
- In practice this means Windows may hydrate the source, perform a local copy, and the adapter may then observe the destination as a new local file that needs upload handling.

Why this limitation exists:

- The CFAPI callback model exposes fetch, delete, and rename/move notifications, but it does not expose a file-copy callback that lets the provider replace Explorer's copy with a remote copy primitive.
- Windows does expose `IStorageProviderCopyHook`, but that hook is for allowing or denying Shell operations on cloud folders, not for handing a file copy off to the provider implementation.

What the backend already supports:

- BerryKeep already has a server-side metadata copy operation in the client and server layers.
- The client-side entry point is `copy_path` in [`../client-sdk/src/berrykeep_client.rs`](../client-sdk/src/berrykeep_client.rs).
- The server-side implementation is `copy_object_path` in [`../server-node-sdk/src/storage.rs`](../server-node-sdk/src/storage.rs).

What could still be improved later:

- detect that a newly created local file is really a copy of an existing cloud-backed file
- call the remote `copy_path` operation instead of re-uploading unchanged content
- repair the local destination back into a clean dehydrated placeholder after the copy settles

That would likely avoid the expensive re-upload, but it still would not guarantee that Explorer skips the initial local copy or hydration work.

## Scope Boundary

This README is about sync-root and file-operation behavior of the Windows CFAPI adapter.

Thumbnail behavior for dehydrated placeholders is documented separately in:

- [`../../windows/thumbnail-provider/README.md`](../../windows/thumbnail-provider/README.md)
