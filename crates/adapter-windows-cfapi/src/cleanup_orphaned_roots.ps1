param([switch]$Apply, [switch]$SelfTest)
$ErrorActionPreference = 'Stop'
$base = 'HKLM:\SOFTWARE\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager'
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$uuid = '[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}'

function Normalize-RootPath($path) {
    if (-not $path) { return }
    # Rust canonicalization returns verbatim paths; registry paths usually do not.
    if ($path.StartsWith('\\?\UNC\', [StringComparison]::OrdinalIgnoreCase)) {
        $path = '\\' + $path.Substring(8)
    } elseif ($path.StartsWith('\\?\', [StringComparison]::OrdinalIgnoreCase)) {
        $path = $path.Substring(4)
    }
    [IO.Path]::GetFullPath($path).TrimEnd('\')
}

function Test-TempRootAvailable([string]$Path) {
    return Test-Path -LiteralPath (Normalize-RootPath $Path) -PathType Container -ErrorAction Stop
}

function Get-ExistingTempRoots([string[]]$Paths) {
    $Paths | Where-Object { $_ } | ForEach-Object { Normalize-RootPath $_ } |
        Where-Object { Test-TempRootAvailable $_ } |
        Select-Object -Unique
}

function Test-RootPathMissing([string]$path) {
    # PowerShell 5.1 does not reliably resolve verbatim filesystem paths.
    # Eligibility and existence checks must use the same normalized path.
    return -not (Test-Path -LiteralPath (Normalize-RootPath $path) -ErrorAction Stop)
}

# Restrict both the account ID and the registered path to known test fixtures.
# An absent production path (e.g. a disconnected disk) is never sufficient.
function Test-OrphanCandidate($id, $path, $tempRoot) {
    if (-not $path -or -not [IO.Path]::IsPathRooted($path)) { return $false }
    $full = Normalize-RootPath $path
    $prefix = (Normalize-RootPath $tempRoot) + '\'
    if (-not $full.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase)) { return $false }
    $relative = $full.Substring($prefix.Length)
    $parts = $id -split '!', 3
    if ($parts.Count -ne 3 -or $parts[0] -notmatch '^(BerryKeep|Ironmesh)$') { return $false }
    $account = $parts[2]
    $brand = '(?:berrykeep|ironmesh)'
    $child = '(?:\\sync[0-9]*)?$'
    if ($account -match "^test-(placeholder-metadata|monitor)-([a-z0-9-]+-$uuid)$") {
        return $relative -match "^$brand-$([regex]::Escape($Matches[1]))-$([regex]::Escape($Matches[2]))$child"
    }
    if ($account -match "^(test-sync-root|registration-refresh|registration-failure)-($uuid)$") {
        $unique = [regex]::Escape($Matches[2])
        return $relative -match "^$brand-(?:apply-action-plan-[a-z0-9-]+|registration-refresh|registration-failure)-$unique$child"
    }
    if ($account -match "^$brand-ea-staging-[0-9a-f]{32}$") {
        return $relative -match "^$([regex]::Escape($account))$child"
    }
    # The managed cluster workload uses fresh_data_dir("windows-cfapi-cluster-sync-root")
    # rather than the usual cfapi-* fixture prefix. Match its specific account.
    if ($account -match "^$brand\.systemtest\.cluster\.load(?:\.[0-9a-f]{16})?$" -and
        $relative -match "^$brand-windows-cfapi-cluster-sync-root-$uuid$") {
        return $true
    }
    if ($account -match "^$brand\.systemtest\.[a-z0-9_.-]+$") {
        return $relative -match "^$brand-cfapi-[a-z0-9-]+-$uuid$child"
    }
    return $false
}

function Test-MissingOrphanCandidate($id, $path, $tempRoot) {
    # Check availability again on each candidate (including the pre-mutation
    # re-read), not just at discovery. A detached temp volume is not a missing root.
    return (Test-OrphanCandidate $id $path $tempRoot) -and
        (Test-TempRootAvailable $tempRoot) -and
        (Test-RootPathMissing $path) -and
        (Test-TempRootAvailable $tempRoot)
}

function Get-OrphanCandidate($keyPath) {
    $key = Get-Item -LiteralPath $keyPath -ErrorAction Stop
    try {
        $users = Get-Item -LiteralPath ($key.PSPath + '\UserSyncRoots') -ErrorAction SilentlyContinue
        if (-not $users) { return }
        try {
            if ($users.GetValueNames().Count -ne 1) { return }
            $path = $users.GetValue($sid)
            foreach ($tempRoot in $tempRoots) {
                if (Test-MissingOrphanCandidate $key.PSChildName $path $tempRoot) {
                    return [pscustomobject]@{ Id = $key.PSChildName; Path = $path }
                }
            }
        } finally {
            $users.Dispose()
        }
    } finally {
        $key.Dispose()
    }
}

if ($SelfTest) {
    $t = 'C:\Users\tester\AppData\Local\Temp'
    $u = '0b790b44-cb75-4ff4-913b-dc7e27ef45da'
    $testId = "BerryKeep!sid!test-placeholder-metadata-warm-ancestor-topology-$u"
    $testPath = "$t\berrykeep-placeholder-metadata-warm-ancestor-topology-$u\sync"
    $cases = @(
        @($testId, $testPath, $true),
        @('BerryKeep!sid!production', $testPath, $false),
        @($testId, 'D:\berrykeep\production', $false),
        @($testId, "$t\berrykeep-placeholder-metadata-warm-ancestor-topology-ffffffff-ffff-ffff-ffff-ffffffffffff\sync", $false),
        @("Ironmesh!sid!test-monitor-abc-$u", "$t\ironmesh-monitor-abc-$u", $true),
        @('BerryKeep!sid!berrykeep-ea-staging-7286cc17388a406691aafe71b2117c89', "$t\berrykeep-ea-staging-7286cc17388a406691aafe71b2117c89\sync3", $true),
        @('OtherProvider!sid!berrykeep.systemtest.abc', "$t\berrykeep-cfapi-case-$u", $false),
        @('BerryKeep!sid!berrykeep.systemtest.abc', "$t\berrykeep-cfapi-case-$u", $true),
        @('BerryKeep!sid!ironmesh.systemtest.abc', "$t\berrykeep-cfapi-case-$u", $true),
        @('BerryKeep!sid!berrykeep.systemtest.cluster.load.0123456789abcdef', "$t\berrykeep-windows-cfapi-cluster-sync-root-$u", $true),
        @('Ironmesh!sid!ironmesh.systemtest.cluster.load', "$t\ironmesh-windows-cfapi-cluster-sync-root-$u", $true),
        @('BerryKeep!sid!berrykeep.systemtest.other', "$t\berrykeep-windows-cfapi-cluster-sync-root-$u", $false),
        @('BerryKeep!sid!berrykeep.systemtest.cluster.load', "$t\berrykeep-windows-cfapi-other-$u", $false),
        @('BerryKeep!sid!production', "$t\berrykeep-windows-cfapi-cluster-sync-root-$u", $false),
        @($testId, "$testPath\", $true)
    )
    $regressions = @()
    foreach ($case in $cases) {
        if ((Test-OrphanCandidate $case[0] $case[1] $t) -ne $case[2]) {
            $regressions += "Unexpected eligibility: $($case[0]) [$($case[1])]"
        }
    }
    if (-not (Test-OrphanCandidate $testId "D:\RedirectedTemp\berrykeep-placeholder-metadata-warm-ancestor-topology-$u\sync" '\\?\D:\RedirectedTemp')) {
        throw 'Redirected or verbatim temp root was not recognized'
    }
    $fixture = Join-Path ([IO.Path]::GetTempPath()) ("berrykeep-orphan-selftest-" + [guid]::NewGuid())
    $null = [IO.Directory]::CreateDirectory($fixture)
    try {
        $full = Normalize-RootPath $fixture
        $verbatim = if ($full.StartsWith('\\')) { '\\?\UNC\' + $full.Substring(2) } else { '\\?\' + $full }
        $missingTemp = Join-Path $full 'unavailable-temp'
        $roots = @(Get-ExistingTempRoots @($verbatim, $missingTemp))
        if ($roots.Count -ne 1 -or $roots[0] -ne $full) {
            $regressions += 'Temp-root discovery included an unavailable root or skipped an existing verbatim root'
        }
        $missingFixture = Join-Path $missingTemp "berrykeep-placeholder-metadata-warm-ancestor-topology-$u"
        if (Test-MissingOrphanCandidate $testId $missingFixture $missingTemp) {
            $regressions += 'An unavailable temp root was considered evidence of an orphan'
        }
        $missingFixture = Join-Path $full "berrykeep-placeholder-metadata-warm-ancestor-topology-$u"
        if (-not (Test-MissingOrphanCandidate $testId $missingFixture $full)) {
            $regressions += 'A genuine orphan under an available temp root was not recognized'
        }
        if ((Test-RootPathMissing $full) -or (Test-RootPathMissing $verbatim)) {
            throw 'An existing root was incorrectly considered missing'
        }
        if (-not (Test-RootPathMissing ($full + '\missing')) -or
            -not (Test-RootPathMissing ($verbatim + '\missing'))) {
            throw 'A genuinely missing root was not recognized'
        }
    } finally {
        [IO.Directory]::Delete($fixture, $false)
    }
    if ($regressions.Count -gt 0) { throw ($regressions -join '; ') }
    # Exercise early-return and exception paths without touching the live registry.
    & {
        $mockKey = [pscustomobject]@{ PSPath = 'mock-root'; PSChildName = 'mock-id'; Disposed = $false }
        $mockUsers = [pscustomobject]@{ Disposed = $false; ThrowOnRead = $false }
        $mockKey | Add-Member -MemberType ScriptMethod -Name Dispose -Value { $this.Disposed = $true }
        $mockUsers | Add-Member -MemberType ScriptMethod -Name Dispose -Value { $this.Disposed = $true }
        $mockUsers | Add-Member -MemberType ScriptMethod -Name GetValueNames -Value {
            if ($this.ThrowOnRead) { throw 'injected registry read failure' }
            return @('one', 'two')
        }
        function Get-Item($LiteralPath, $ErrorAction) {
            if ($LiteralPath -eq 'mock-root') { return $mockKey }
            if ($LiteralPath -eq 'mock-root\UserSyncRoots') { return $mockUsers }
            throw "Unexpected mock key: $LiteralPath"
        }
        $null = Get-OrphanCandidate 'mock-root'
        if (-not $mockKey.Disposed -or -not $mockUsers.Disposed) {
            throw 'Registry handles were not disposed on early return'
        }
        $mockKey.Disposed = $false
        $mockUsers.Disposed = $false
        $mockUsers.ThrowOnRead = $true
        $threw = $false
        try { $null = Get-OrphanCandidate 'mock-root' } catch { $threw = $true }
        if (-not $threw -or -not $mockKey.Disposed -or -not $mockUsers.Disposed) {
            throw 'Registry handles were not disposed on a read error'
        }
    }
    Write-Output 'Orphan candidate tests passed.'
    return
}

$tempRoots = @(Get-ExistingTempRoots @(
    (Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local\Temp'),
    $env:TEMP,
    $env:BERRYKEEP_ORPHAN_TEMP
))
$failed = 0
$found = 0
$manager = Get-Item -LiteralPath $base
try {
    $names = $manager.GetSubKeyNames()
} finally {
    $manager.Dispose()
}
foreach ($name in $names) {
    if ($name -notmatch '^(BerryKeep|Ironmesh)!') { continue }
    try {
        $keyPath = Join-Path $base $name
        $candidate = Get-OrphanCandidate $keyPath
        if (-not $candidate) { continue }
        $found++
        if (-not $Apply) {
            Write-Output "Would unregister: $($candidate.Id) [$($candidate.Path)]"
            continue
        }
        # Re-read ownership, path and absence immediately before mutation.
        $current = Get-OrphanCandidate $keyPath
        if (-not $current -or $current.Path -ne $candidate.Path) { continue }
        $null = [Windows.Storage.Provider.StorageProviderSyncRootManager,Windows.Storage.Provider,ContentType=WindowsRuntime]
        [Windows.Storage.Provider.StorageProviderSyncRootManager]::Unregister($candidate.Id)
        if (Test-Path -LiteralPath $keyPath -ErrorAction Stop) {
            throw 'Windows still reports the registration after unregistering it'
        }
        Write-Output "Unregistered: $($candidate.Id)"
    }
    catch {
        $failed++
        Write-Warning "${name}: $_"
    }
}
Write-Output "Found $found eligible orphaned test registrations; failures: $failed."
if ($failed -gt 0) { exit 1 }
