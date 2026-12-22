//! Portable artifact budgets. The three writer settings travel with the
//! inventory. Reader limits always come from the local host.
use super::*;

pub(super) const MIB: u64 = 1 << 20;
pub(super) const GIB: u64 = 1 << 30;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompanionLimits {
    pub target_bytes: u64,
    pub volume_bytes: u64,
    pub page_bytes: u64,
    pub inventory_bytes: u64,
    pub total_bytes: u64,
    pub max_volumes: usize,
    pub max_groups: usize,
    pub transfer: TransferLimits,
}
impl Default for CompanionLimits {
    fn default() -> Self {
        Self {
            target_bytes: 64 * MIB,
            volume_bytes: 256 * MIB,
            page_bytes: MIB,
            inventory_bytes: 128 * MIB,
            total_bytes: 80 * GIB,
            max_volumes: 2048,
            max_groups: 128,
            transfer: Default::default(),
        }
    }
}
impl CompanionLimits {
    pub fn validate(self, assets: AssetLimits) -> Result<()> {
        assets.validate()?;
        ensure!(
            (1..=256 * MIB).contains(&self.target_bytes)
                && self.target_bytes <= self.volume_bytes
                && self.volume_bytes <= GIB,
            "invalid companion target_bytes or volume_bytes"
        );
        ensure!(
            self.volume_bytes >= framed(assets.max_file_bytes) + 1024
                && text_bound(framed(input::DOCUMENT_CAP) + 1024) <= self.volume_bytes,
            "volume_bytes must admit a maximum asset and case record with framing"
        );
        ensure!(
            (1..=8 * MIB).contains(&self.page_bytes)
                && self.page_bytes <= self.inventory_bytes
                && self.inventory_bytes <= GIB
                && (self.inventory_bytes..=1040 * GIB).contains(&self.total_bytes),
            "invalid companion page_bytes, inventory_bytes or total_bytes"
        );
        ensure!(
            (1..=8192).contains(&self.max_volumes) && (1..=512).contains(&self.max_groups),
            "invalid companion max_volumes or max_groups"
        );
        self.transfer
            .validate(self.volume_bytes, self.inventory_bytes)
    }
}

pub(super) fn framed(len: u64) -> u64 {
    512 + len.next_multiple_of(512)
}
pub(super) fn text_bound(len: u64) -> u64 {
    len + len.div_ceil(16) + 65536
}

/// Registry publication budgets. Each transfer owns at most one bounded
/// temporary file and a streaming buffer, including during retries.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TransferLimits {
    pub concurrency: usize,
    pub buffer_bytes: usize,
    pub disk_bytes: u64,
    pub attempts: u32,
    pub idle_seconds: u64,
    pub request_seconds: u64,
    pub staging_seconds: u64,
}
impl Default for TransferLimits {
    fn default() -> Self {
        Self {
            concurrency: 4,
            buffer_bytes: 262144,
            disk_bytes: GIB,
            attempts: 3,
            idle_seconds: 15,
            request_seconds: 120,
            staging_seconds: 86400,
        }
    }
}
impl TransferLimits {
    fn validate(self, volume: u64, inventory: u64) -> Result<()> {
        ensure!(
            (1..=8).contains(&self.concurrency)
                && (1..=1048576).contains(&self.buffer_bytes)
                && (1..=8 * GIB).contains(&self.disk_bytes),
            "invalid companion transfer concurrency, buffer_bytes or disk_bytes"
        );
        let needed = self.concurrency as u64 * volume.max(inventory);
        ensure!(
            self.disk_bytes >= needed,
            "companion transfers need {needed} disk bytes, configured {}, maximum {}",
            self.disk_bytes,
            8 * GIB
        );
        ensure!(
            (1..=8).contains(&self.attempts)
                && (1..=120).contains(&self.idle_seconds)
                && (self.idle_seconds..=600).contains(&self.request_seconds)
                && (self.request_seconds..=604800).contains(&self.staging_seconds),
            "invalid companion transfer attempts, idle_seconds, request_seconds or staging_seconds"
        );
        Ok(())
    }
}
