param([switch]$Apply, [switch]$SelfTest)
$ErrorActionPreference = 'Stop'
$base = 'HKLM:\SOFTWARE\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager'
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$temp = Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local\Temp'
$uuid = '[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}'
$singleId = $env:BERRYKEEP_ORPHAN_ID
$singlePath = $env:BERRYKEEP_ORPHAN_PATH

# Restrict both the account ID and the registered path to known test fixtures.
# An absent production path (e.g. a disconnected disk) is never sufficient.
function Test-OrphanCandidate($id, $path, $tempRoot) {
    if (-not $path -or -not [IO.Path]::IsPathRooted($path)) { return $false }
    $full = [IO.Path]::GetFullPath($path)
    $prefix = $tempRoot.TrimEnd('\') + '\'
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
        @('BerryKeep!sid!berrykeep.systemtest.abc', "$t\berrykeep-cfapi-case-$u", $true)
    )
    foreach ($case in $cases) {
        if ((Test-OrphanCandidate $case[0] $case[1] $t) -ne $case[2]) {
            throw "Unexpected eligibility: $($case[0]) [$($case[1])]"
        }
    }
    Write-Output 'Orphan candidate tests passed.'
    return
}

function Get-OrphanCandidate($key) {
    $users = Get-Item -LiteralPath ($key.PSPath + '\UserSyncRoots') -ErrorAction SilentlyContinue
    if (-not $users -or $users.GetValueNames().Count -ne 1) { return }
    $path = $users.GetValue($sid)
    $eligible = if ($singleId) {
        $key.PSChildName -eq $singleId -and $path -eq $singlePath -and
            $singleId -match '^BerryKeep![^!]+!berrykeep\.systemtest\.'
    } else {
        Test-OrphanCandidate $key.PSChildName $path $temp
    }
    if ($eligible -and
        -not (Test-Path -LiteralPath $path -ErrorAction Stop)) {
        [pscustomobject]@{ Id = $key.PSChildName; Path = $path }
    }
}

$failed = 0
$found = 0
$names = (Get-Item -LiteralPath $base).GetSubKeyNames()
foreach ($name in $names) {
    if ($singleId -and $name -ne $singleId) { continue }
    if ($name -notmatch '^(BerryKeep|Ironmesh)!') { continue }
    try {
        $key = Get-Item -LiteralPath (Join-Path $base $name)
        $candidate = Get-OrphanCandidate $key
        if (-not $candidate) {
            if ($singleId) { throw 'Explicit test ID does not match a missing root owned by this user' }
            continue
        }
        $found++
        if (-not $Apply) {
            Write-Output "Would unregister: $($candidate.Id) [$($candidate.Path)]"
            continue
        }
        # Re-read ownership, path and absence immediately before mutation.
        $current = Get-OrphanCandidate (Get-Item -LiteralPath $key.PSPath)
        if (-not $current -or $current.Path -ne $candidate.Path) {
            if ($singleId) { throw 'Test root changed before unregistering' }
            continue
        }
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
