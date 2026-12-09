//! Shared receipt and expansion limits for portable evaluator packages.

use anyhow::{
    Context,
    ensure,
};

pub(crate) const MAX_MANIFEST: u64 = 1024 * 1024;

/// Operator limits for receiving and validating portable evaluator packages.
#[derive(Clone, Copy, Debug)]
pub struct PackageLimits {
    /// Maximum compressed tarball bytes.
    pub archive_bytes: u64,
    /// Maximum bytes in the Wasm component.
    pub wasm_bytes: u64,
    /// Maximum UTF-8 bytes in the optional root README.
    pub readme_bytes: u64,
    /// Maximum bytes per supporting file.
    pub asset_bytes: u64,
    /// Maximum combined bytes in the README and its supporting files.
    pub documentation_bytes: u64,
    /// Maximum regular archive files, including the manifest and Wasm.
    pub file_count: u64,
}

impl PackageLimits {
    pub(crate) const DEFAULT: Self = Self {
        archive_bytes: 86 * 1024 * 1024,
        wasm_bytes: crate::contracts::evaluator_abi::MAX_WASM_ARTIFACT_BYTES,
        readme_bytes: 256 * 1024,
        asset_bytes: 5 * 1024 * 1024,
        documentation_bytes: 20 * 1024 * 1024,
        file_count: 128,
    };

    pub(crate) fn validate(self) -> anyhow::Result<()> {
        self.expanded_bytes().map(drop)
    }

    /// Tar framing permits one header and up to one block of padding per file.
    /// The raw stream cap also charges trailing zero padding and gzip members.
    pub(super) fn expanded_bytes(self) -> anyhow::Result<u64> {
        ensure!(
            [
                self.archive_bytes,
                self.wasm_bytes,
                self.readme_bytes,
                self.asset_bytes,
                self.documentation_bytes,
                self.file_count
            ]
            .into_iter()
            .all(|value| value > 0 && value < usize::MAX as u64),
            "evaluator package limits must be positive and fit the host"
        );
        let expanded = self
            .file_count
            .checked_mul(1024)
            .and_then(|bytes| bytes.checked_add(1024 + MAX_MANIFEST))
            .and_then(|bytes| bytes.checked_add(self.wasm_bytes))
            .and_then(|bytes| bytes.checked_add(self.documentation_bytes))
            .context("expanded evaluator package limit overflows")?;
        ensure!(
            expanded < usize::MAX as u64,
            "expanded evaluator package limit exceeds host capacity"
        );
        Ok(expanded)
    }
}

impl Default for PackageLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}
