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
        Ok(())
    }
}

pub(super) fn framed(len: u64) -> u64 {
    512 + len.next_multiple_of(512)
}
pub(super) fn text_bound(len: u64) -> u64 {
    len + len.div_ceil(16) + 65536
}
