//! Per-source connection accounting shared by client listeners.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

/// Key for a client listener's per-source connection cap: IPv4 by `/32`,
/// IPv6 by `/64`. An IPv4-mapped IPv6 address is keyed as that IPv4.
pub fn source_group(ip: IpAddr) -> u128 {
    match ip.to_canonical() {
        IpAddr::V4(v4) => u128::from(u32::from(v4)),
        IpAddr::V6(v6) => {
            let o = v6.octets();
            let high = u64::from_be_bytes([o[0], o[1], o[2], o[3], o[4], o[5], o[6], o[7]]);
            u128::from(high) | (1u128 << 64)
        }
    }
}

/// One connection's place in its source group's share, returned on drop.
pub struct SourceShare {
    counts: Arc<Mutex<HashMap<u128, usize>>>,
    key: u128,
}

impl SourceShare {
    /// `None` when `ip`'s source group already holds `share` connections.
    pub fn take(
        counts: &Arc<Mutex<HashMap<u128, usize>>>,
        ip: IpAddr,
        share: usize,
    ) -> Option<Self> {
        let key = source_group(ip);
        let mut g = counts.lock().unwrap_or_else(|e| e.into_inner());
        let n = g.entry(key).or_default();
        if *n >= share {
            return None;
        }
        *n += 1;
        Some(Self {
            counts: Arc::clone(counts),
            key,
        })
    }
}

impl Drop for SourceShare {
    fn drop(&mut self) {
        let mut g = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = g.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                g.remove(&self.key);
            }
        }
    }
}
