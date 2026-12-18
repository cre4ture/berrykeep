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

$tempRoots = @(
    (Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local\Temp'),
    $env:TEMP,
    $env:BERRYKEEP_ORPHAN_TEMP
) | Where-Object { $_ } | ForEach-Object { Normalize-RootPath $_ } | Select-Object -Unique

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
    if ($account -match "^$brand\.systemtest\.[a-z0-9_.-]+$") {
        return $relative -match "^$brand-cfapi-[a-z0-9-]+-$uuid$child"
    }
    return $false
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
        @($testId, "$testPath\", $true)
    )
    foreach ($case in $cases) {
        if ((Test-OrphanCandidate $case[0] $case[1] $t) -ne $case[2]) {
            throw "Unexpected eligibility: $($case[0]) [$($case[1])]"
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
    Write-Output 'Orphan candidate tests passed.'
    return
}

function Get-OrphanCandidate($key) {
    $users = Get-Item -LiteralPath ($key.PSPath + '\UserSyncRoots') -ErrorAction SilentlyContinue
    if (-not $users -or $users.GetValueNames().Count -ne 1) { return }
    $path = $users.GetValue($sid)
    $eligible = $false
    foreach ($tempRoot in $tempRoots) {
        if (Test-OrphanCandidate $key.PSChildName $path $tempRoot) {
            $eligible = $true
            break
        }
    }
    if ($eligible -and (Test-RootPathMissing $path)) {
        [pscustomobject]@{ Id = $key.PSChildName; Path = $path }
    }
}

$failed = 0
$found = 0
$names = (Get-Item -LiteralPath $base).GetSubKeyNames()
foreach ($name in $names) {
    if ($name -notmatch '^(BerryKeep|Ironmesh)!') { continue }
    try {
        $key = Get-Item -LiteralPath (Join-Path $base $name)
        $candidate = Get-OrphanCandidate $key
        if (-not $candidate) { continue }
        $found++
        if (-not $Apply) {
            Write-Output "Would unregister: $($candidate.Id) [$($candidate.Path)]"
            continue
        }
        # Re-read ownership, path and absence immediately before mutation.
        $current = Get-OrphanCandidate (Get-Item -LiteralPath $key.PSPath)
        if (-not $current -or $current.Path -ne $candidate.Path) { continue }
        $null = [Windows.Storage.Provider.StorageProviderSyncRootManager,Windows.Storage.Provider,ContentType=WindowsRuntime]
        [Windows.Storage.Provider.StorageProviderSyncRootManager]::Unregister($candidate.Id)
        if (Test-Path -LiteralPath $key.PSPath -ErrorAction Stop) {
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
