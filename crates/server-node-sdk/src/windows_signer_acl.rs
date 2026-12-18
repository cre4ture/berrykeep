//! Native Windows private-directory protection, also exercised by the CI probe.

use std::{io, path::Path, process::Command};

pub(crate) fn protect(directory: &Path) -> io::Result<()> {
    // Pass the path through the environment, never through script interpolation.
    let output = Command::new("powershell.exe")
        .args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            include_str!("private_signer_acl.ps1"),
        ])
        .env("BERRYKEEP_PRIVATE_SIGNER_DIRECTORY", directory)
        .output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "Windows signer ACL command failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(())
}
