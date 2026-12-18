$ErrorActionPreference = 'Stop'
$directory = [Environment]::GetEnvironmentVariable('BERRYKEEP_PRIVATE_SIGNER_DIRECTORY')
$identity = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$acl = [System.Security.AccessControl.DirectorySecurity]::new()
$acl.SetAccessRuleProtection($true, $false)
$acl.SetOwner($identity)
$principals = @($identity.Value, 'S-1-5-18', 'S-1-5-32-544')
foreach ($sid in $principals) {
    $principal = [System.Security.Principal.SecurityIdentifier]::new($sid)
    $rule = [System.Security.AccessControl.FileSystemAccessRule]::new(
        $principal, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow')
    $acl.AddAccessRule($rule)
}
# Use .NET directly: a service launched from PowerShell 7 can inherit a module
# path whose Security cmdlets cannot load in Windows PowerShell 5.1.
[System.IO.Directory]::SetAccessControl($directory, $acl)
