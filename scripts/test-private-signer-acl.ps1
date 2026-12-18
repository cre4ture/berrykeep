$ErrorActionPreference = 'Stop'
$testDirectory = Join-Path ([System.IO.Path]::GetTempPath()) ('BerryKeep signer ACL ' + [guid]::NewGuid())
$previousDirectory = $env:BERRYKEEP_PRIVATE_SIGNER_DIRECTORY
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
    & powershell.exe -NoProfile -NonInteractive -Command $script
    if ($LASTEXITCODE -ne 0) { throw "Repeated signer ACL command failed with exit $LASTEXITCODE" }
    Assert-PrivateAcl $testDirectory
    Assert-PrivateAcl $keyPath
    Write-Host 'Private signer ACL creation, inheritance, and repeated application passed.'
} finally {
    $env:BERRYKEEP_PRIVATE_SIGNER_DIRECTORY = $previousDirectory
    if (Test-Path -LiteralPath $testDirectory) {
        Remove-Item -LiteralPath $testDirectory -Recurse -Force
    }
}
