$ErrorActionPreference = 'Stop'
$testDirectory = Join-Path ([System.IO.Path]::GetTempPath()) ('BerryKeep signer ACL ' + [guid]::NewGuid())
$previousDirectory = $env:BERRYKEEP_PRIVATE_SIGNER_DIRECTORY
$previousModulePath = $env:PSModulePath
$productionScript = Join-Path $PSScriptRoot '../crates/server-node-sdk/src/private_signer_acl.ps1'
$identity = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$expectedSids = @($identity.Value, 'S-1-5-18', 'S-1-5-32-544') | Sort-Object -Unique

function Assert-PrivateAcl([string] $Path) {
    $acl = Get-Acl -LiteralPath $Path
    $actualSids = @($acl.Access | ForEach-Object {
        if ($_.AccessControlType -ne 'Allow') { throw "Unexpected deny rule on $Path" }
        $_.IdentityReference.Translate([System.Security.Principal.SecurityIdentifier]).Value
    }) | Sort-Object -Unique
    if (Compare-Object $expectedSids $actualSids) {
        throw "Unexpected principals on ${Path}: $($actualSids -join ', ')"
    }
}

try {
    New-Item -ItemType Directory -Path $testDirectory | Out-Null
    $env:BERRYKEEP_PRIVATE_SIGNER_DIRECTORY = $testDirectory
    $script = Get-Content -Raw -LiteralPath $productionScript
    # Match the runtime's native Windows PowerShell invocation, including the
    # environment-based path and command argument rather than a script file.
    & powershell.exe -NoProfile -NonInteractive -Command $script
    if ($LASTEXITCODE -ne 0) { throw "Signer ACL command failed with exit $LASTEXITCODE" }
    $acl = Get-Acl -LiteralPath $testDirectory
    if (-not $acl.AreAccessRulesProtected) { throw 'Signer directory inherits permissions' }
    if ($acl.GetOwner([System.Security.Principal.SecurityIdentifier]).Value -ne $identity.Value) {
        throw 'Signer directory has an unexpected owner'
    }
    Assert-PrivateAcl $testDirectory
    $keyPath = Join-Path $testDirectory 'test-key.txt'
    Set-Content -LiteralPath $keyPath -Value 'non-secret test material'
    Assert-PrivateAcl $keyPath
    # Compile the exact std-only production helper as a small native probe, so
    # Rust-to-PowerShell argument handling is covered without building the server.
    $modulePath = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../crates/server-node-sdk/src/windows_signer_acl.rs'))
    $probeSource = Join-Path $testDirectory 'probe.rs'
    $probeExecutable = Join-Path $testDirectory 'probe.exe'
    @"
#[path = r###"$modulePath"###]
mod windows_signer_acl;
fn main() {
    let path = std::env::var_os("BERRYKEEP_PRIVATE_SIGNER_DIRECTORY").unwrap();
    windows_signer_acl::protect(std::path::Path::new(&path)).unwrap();
}
"@ | Set-Content -LiteralPath $probeSource
    & rustc --edition=2021 --crate-name signer_acl_probe $probeSource -o $probeExecutable
    if ($LASTEXITCODE -ne 0) { throw "Signer ACL probe build failed with exit $LASTEXITCODE" }
    # Match Cargo launched from pwsh: Windows PowerShell must work even when
    # its parent supplies only PowerShell 7's incompatible module directory.
    $env:PSModulePath = Join-Path $PSHOME 'Modules'
    & $probeExecutable
    if ($LASTEXITCODE -ne 0) { throw "Native signer ACL command failed with exit $LASTEXITCODE" }
    $env:PSModulePath = $previousModulePath
    Assert-PrivateAcl $testDirectory
    Assert-PrivateAcl $keyPath
    Write-Host 'Private signer ACL creation, inheritance, and repeated application passed.'
} finally {
    $env:BERRYKEEP_PRIVATE_SIGNER_DIRECTORY = $previousDirectory
    $env:PSModulePath = $previousModulePath
    if (Test-Path -LiteralPath $testDirectory) {
        Remove-Item -LiteralPath $testDirectory -Recurse -Force
    }
}
