param([switch]$Apply, [switch]$SelfTest, [switch]$SkipJunctionTest)
$ErrorActionPreference = 'Stop'
$uuid = '[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}'
$minimumAge = [TimeSpan]::FromDays(1)
$syncRootKey = 'HKLM:\SOFTWARE\Microsoft\Windows\CurrentVersion\Explorer\SyncRootManager'

# Resolve existing path components, including DOS short names, before comparing
# registered paths. A missing child does not make its existing parent disposable.
Add-Type -TypeDefinition @'
using System;
using System.Text;
using System.Runtime.InteropServices;
public static class BerryKeepTempPath {
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    public static extern uint GetLongPathName(string path, StringBuilder result, uint capacity);
}
'@

function Get-ComparablePath([string]$Path) {
    if ($Path.StartsWith('\\?\UNC\', [StringComparison]::OrdinalIgnoreCase)) {
        $Path = '\\' + $Path.Substring(8)
    } elseif ($Path.StartsWith('\\?\', [StringComparison]::OrdinalIgnoreCase)) {
        $Path = $Path.Substring(4)
    }
    if ($Path -notmatch '^(?:[a-z]:\\|\\\\[^\\]+\\[^\\]+)') {
        throw "Not an absolute Windows path: $Path"
    }
    $full = [IO.Path]::GetFullPath($Path)
    $buffer = New-Object Text.StringBuilder 32768
    $length = [BerryKeepTempPath]::GetLongPathName($full, $buffer, $buffer.Capacity)
    $code = [Runtime.InteropServices.Marshal]::GetLastWin32Error()
    if ($length -gt 0 -and $length -lt $buffer.Capacity) {
        return $buffer.ToString().TrimEnd('\')
    }
    if ($length -ne 0 -or $code -notin @(2, 3)) {
        throw "Cannot resolve path $full (Win32 error $code)"
    }
    $parent = [IO.Path]::GetDirectoryName($full)
    if (-not $parent) { throw "Cannot resolve volume for $full" }
    return (Get-ComparablePath $parent) + '\' + [IO.Path]::GetFileName($full)
}

function Get-ExistingTempRoots([string[]]$Paths) {
    # Canonicalized Rust paths have a verbatim prefix that PowerShell's
    # FileSystem provider may not recognize. Normalize before testing existence.
    $Paths | Where-Object { $_ } | ForEach-Object { Get-ComparablePath $_ } |
        Where-Object { Test-Path -LiteralPath $_ -PathType Container -ErrorAction Stop } |
        Select-Object -Unique
}

function Test-Within([string]$Path, [string]$Parent) {
    return $Path.Equals($Parent, [StringComparison]::OrdinalIgnoreCase) -or
        $Path.StartsWith($Parent.TrimEnd('\') + '\', [StringComparison]::OrdinalIgnoreCase)
}

function Test-TestDirectoryName([string]$Name, [int[]]$LivePids) {
    # These are exact historical test/ephemeral fixture formats, not a broad
    # berrykeep-* wildcard. Durable state and registered sync-root parents
    # are intentionally excluded.
    if ($Name -match '^(?:berrykeep|ironmesh)-(?:sync-agent-test|work)-([1-9][0-9]{0,9})-[0-9]+$') {
        $owner = 0
        return [int]::TryParse($Matches[1], [ref]$owner) -and $owner -notin $LivePids
    }
    return $Name -match "^(?:berrykeep|ironmesh)-(?:cfapi-work|namespace-choice|upload-cancellation|chain-state|startup-repair-main-sqlite)-$uuid$"
}

function Test-NoReparseAncestors([string]$Path) {
    for ($current = $Path; $current; $current = [IO.Path]::GetDirectoryName($current)) {
        $item = Get-Item -LiteralPath $current -Force
        if (-not $item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            return $false
        }
    }
    return $true
}

function Get-EmptyTreePlan($Directory, [datetime]$Cutoff) {
    # Return no plan if even one entry contains data, is too recent or is a
    # reparse point. Never traverse reparse points.
    $queue = New-Object 'System.Collections.Generic.Queue[string]'
    $plan = New-Object 'System.Collections.Generic.List[string]'
    $queue.Enqueue($Directory)
    while ($queue.Count -gt 0) {
        $path = $queue.Dequeue()
        if (-not (Test-NoReparseAncestors $path)) { return }
        $item = Get-Item -LiteralPath $path -Force
        if ($item.LastWriteTimeUtc -gt $Cutoff -or $item.CreationTimeUtc -gt $Cutoff) { return }
        $plan.Add($path)
        foreach ($child in (Get-ChildItem -LiteralPath $path -Force)) {
            if (-not $child.PSIsContainer -or ($child.Attributes -band [IO.FileAttributes]::ReparsePoint)) { return }
            $queue.Enqueue($child.FullName)
        }
    }
    $plan.Reverse()
    return $plan.ToArray()
}

function Get-RegisteredPaths {
    # Inspect every provider and user, not only BerryKeep. Registry read errors
    # are fatal: absence of evidence is not evidence of absence.
    # Stream the enumeration rather than materializing live key handles up front.
    Get-ChildItem -LiteralPath $syncRootKey | ForEach-Object {
        $key = $_
        try {
            $users = $key.OpenSubKey('UserSyncRoots')
            if ($users) {
                try {
                    foreach ($name in $users.GetValueNames()) {
                        $path = $users.GetValue($name)
                        if ($path -isnot [string] -or -not $path) {
                            throw "Cannot interpret registered path for $($key.PSChildName)"
                        }
                        Get-ComparablePath $path
                    }
                } finally {
                    $users.Dispose()
                }
            }
        } finally {
            $key.Dispose()
        }
    }
}

function Test-RegisteredOverlap([string]$Directory, [string[]]$Registered) {
    $full = Get-ComparablePath $Directory
    foreach ($path in $Registered) {
        if ((Test-Within $full $path) -or (Test-Within $path $full)) { return $true }
    }
    return $false
}

function Assert-Quiescent {
    $maintenancePid = $env:BERRYKEEP_CLEANUP_PID
    $active = @(Get-Process | Where-Object {
        $_.Id.ToString() -ne $maintenancePid -and
        $_.ProcessName -match '(?i)(berrykeep|ironmesh|adapter.windows.cfapi|sync.agent.core|^cargo$|^rustc$|system.tests)'
    })
    if ($active.Count -gt 0) {
        throw "Stop BerryKeep clients, adapters, builds and tests before applying cleanup: $($active.ProcessName -join ', ')"
    }
}

function Remove-EmptyTree([string]$Root, [string]$Directory, [string[]]$Plan) {
    foreach ($path in $Plan) {
        # Recheck containment and all ancestors, and delete non-recursively.
        # If a file appeared after the scan, the OS refuses the deletion.
        if (-not (Test-Within $path $Directory) -or -not (Test-Within $Directory $Root) -or
            $Directory -eq $Root -or -not (Test-NoReparseAncestors $path)) {
            throw "Unsafe path during cleanup: $path"
        }
        [IO.Directory]::Delete($path, $false)
    }
}

if ($SelfTest) {
    # Mock registry handles rather than creating or editing real HKLM keys.
    & {
        function New-MockRegistryKey($Users, [bool]$FailOpen, [string]$Path) {
            $key = [pscustomobject]@{ Users = $Users; FailOpen = $FailOpen; Path = $Path; Disposed = $false; PSChildName = 'mock-key' }
            $key | Add-Member ScriptMethod OpenSubKey { if ($this.FailOpen) { throw 'injected registry open failure' }; return $this.Users }
            $key | Add-Member ScriptMethod GetValueNames { return @('sid') }
            $key | Add-Member ScriptMethod GetValue { return $this.Path }
            $key | Add-Member ScriptMethod Dispose { $this.Disposed = $true }
            return $key
        }
        function Get-ChildItem { param($LiteralPath); $mockKey }
        foreach ($scenario in @('missing', 'valid', 'malformed', 'open-error')) {
            $users = if ($scenario -in @('valid', 'malformed')) {
                New-MockRegistryKey $null $false $(if ($scenario -eq 'valid') { $env:TEMP } else { '' })
            } else { $null }
            $mockKey = New-MockRegistryKey $users ($scenario -eq 'open-error') ''
            $failed = $false
            try { $paths = @(Get-RegisteredPaths) } catch { $failed = $true }
            if ($failed -ne ($scenario -in @('malformed', 'open-error')) -or
                -not $mockKey.Disposed -or ($users -and -not $users.Disposed)) {
                throw "Registry handle disposal/error propagation failed: $scenario"
            }
            if ($scenario -eq 'valid' -and $paths.Count -ne 1) { throw 'Expected one registered path' }
        }
    }
    $sample = '0b790b44-cb75-4ff4-913b-dc7e27ef45da'
    if (-not (Test-TestDirectoryName "berrykeep-cfapi-work-$sample" @()) -or
        -not (Test-TestDirectoryName 'berrykeep-sync-agent-test-123-4' @()) -or
        -not (Test-TestDirectoryName 'ironmesh-work-123-1234567890' @()) -or
        (Test-TestDirectoryName 'berrykeep-sync-agent-test-123-4' @(123)) -or
        (Test-TestDirectoryName 'berrykeep-work-production' @()) -or
        (Test-TestDirectoryName "berrykeep-cfapi-work-$sample-extra" @()) -or
        (Test-TestDirectoryName 'berrykeep-work-9999999999-4' @())) {
        throw 'Unexpected temporary test directory name eligibility'
    }
    $fixture = Join-Path ([IO.Path]::GetTempPath()) ("berrykeep-cleanup-selftest-" + [guid]::NewGuid())
    $dir = Join-Path $fixture "berrykeep-cfapi-work-$sample"
    $state = Join-Path $dir 'state'
    $file = Join-Path $state 'sync-work.sqlite'
    $link = Join-Path $dir 'junction'
    $outside = Join-Path $fixture 'outside'
    $null = [IO.Directory]::CreateDirectory($state)
    $null = [IO.Directory]::CreateDirectory($outside)
    try {
        $full = Get-ComparablePath $fixture
        $verbatim = if ($full.StartsWith('\\')) { '\\?\UNC\' + $full.Substring(2) } else { '\\?\' + $full }
        $roots = @(Get-ExistingTempRoots @($verbatim, ($verbatim + '\missing')))
        if ($roots.Count -ne 1 -or $roots[0] -ne $full) {
            throw 'Configured verbatim temp root was not recognized or a missing root was included'
        }
        $future = [DateTime]::UtcNow.AddMinutes(5)
        $past = [DateTime]::UtcNow.Subtract($minimumAge)
        if (@(Get-EmptyTreePlan $dir $past).Count -ne 0) { throw 'Recent tree eligible' }
        [IO.File]::WriteAllText($file, 'test data')
        if (@(Get-EmptyTreePlan $dir $future).Count -ne 0) { throw 'Nonempty tree eligible' }
        [IO.File]::Delete($file)
        if (-not $SkipJunctionTest) {
            $null = New-Item -ItemType Junction -Path $link -Target $outside
            if (@(Get-EmptyTreePlan $dir $future).Count -ne 0) { throw 'Junction tree eligible' }
            [IO.Directory]::Delete($link, $false)
        } else {
            Write-Warning 'Junction test skipped for restricted test environment.'
        }
        if (-not (Test-RegisteredOverlap $dir @((Get-ComparablePath (Join-Path $state 'missing')))) -or
            -not (Test-RegisteredOverlap $dir @((Get-ComparablePath $state))) -or
            -not (Test-RegisteredOverlap $dir @((Get-ComparablePath $fixture))) -or
            (Test-RegisteredOverlap $dir @((Get-ComparablePath $outside)))) {
            throw 'Unexpected registered path overlap'
        }
        $plan = @(Get-EmptyTreePlan $dir $future)
        if ($plan.Count -ne 2 -or $plan[0] -ne $state) { throw 'Incorrect empty tree plan' }
        [IO.File]::WriteAllText($file, 'late write')
        $refused = $false
        try { Remove-EmptyTree $fixture $dir $plan } catch { $refused = $true }
        if (-not $refused -or -not [IO.File]::Exists($file)) { throw 'Late file was not preserved' }
        [IO.File]::Delete($file)
        Remove-EmptyTree $fixture $dir $plan
        if ([IO.Directory]::Exists($dir) -or -not [IO.Directory]::Exists($outside)) {
            throw 'Cleanup removed the wrong directories'
        }
    } finally {
        if ([IO.File]::Exists($file)) { [IO.File]::Delete($file) }
        foreach ($path in @($link, $state, $dir, $outside, $fixture)) {
            if ([IO.Directory]::Exists($path)) { [IO.Directory]::Delete($path, $false) }
        }
    }
    Write-Output 'Orphan temporary directory tests passed.'
    return
}

if ($Apply) { Assert-Quiescent }
$registered = @(Get-RegisteredPaths)
$cutoff = [DateTime]::UtcNow.Subtract($minimumAge)
$tempRoots = @(Get-ExistingTempRoots @(
    (Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local\Temp'),
    $env:TEMP,
    $env:BERRYKEEP_ORPHAN_TEMP
))
$found = 0
$removed = 0
$failed = 0
$lastRegistryRefresh = 0
foreach ($root in $tempRoots) {
    if ($root -match '^[a-z]:$' -or -not (Test-NoReparseAncestors $root)) { throw "Unsafe temp root: $root" }
    $livePids = @(Get-Process | Select-Object -ExpandProperty Id)
    foreach ($directory in (Get-ChildItem -LiteralPath $root -Directory -Force)) {
        if (-not (Test-TestDirectoryName $directory.Name $livePids)) { continue }
        try {
            $path = $directory.FullName
            $plan = @(Get-EmptyTreePlan $path $cutoff)
            if ($plan.Count -eq 0 -or (Test-RegisteredOverlap $path $registered)) { continue }
            $found++
            if (-not $Apply) {
                Write-Output "Would remove empty test directory: $path"
                continue
            }
            Assert-Quiescent
            $livePids = @(Get-Process | Select-Object -ExpandProperty Id)
            if (-not (Test-TestDirectoryName $directory.Name $livePids)) { continue }
            # Refresh the registry snapshot before the first deletion and in
            # bounded batches. The command must be run with tests stopped.
            if ($removed -eq 0 -or $removed - $lastRegistryRefresh -ge 100) {
                $registered = @(Get-RegisteredPaths)
                $lastRegistryRefresh = $removed
            }
            if (Test-RegisteredOverlap $path $registered) { continue }
            $plan = @(Get-EmptyTreePlan $path $cutoff)
            if ($plan.Count -eq 0) { continue }
            Remove-EmptyTree $root $path $plan
            $removed++
            Write-Output "Removed empty test directory: $path"
        } catch {
            $failed++
            Write-Warning "$($directory.FullName): $_"
        }
    }
}
Write-Output "Found $found eligible empty test directories; removed: $removed; failures: $failed."
if ($failed -gt 0) { exit 1 }
