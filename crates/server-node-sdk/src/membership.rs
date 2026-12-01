//! Durable, monotonic membership decisions. Health updates cannot undo retirement.

use anyhow::{Result, bail};
use common::{ClusterId, NodeId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

pub(crate) const PROTOCOL_VERSION: u32 = 1;
pub(crate) const MAX_REASON_BYTES: usize = 2048;
pub(crate) const PAGE_SIZE: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct NodeRetirement {
    pub schema_version: u32,
    pub retirement_id: Uuid,
    pub cluster_id: ClusterId,
    pub target_node_id: NodeId,
    pub initiated_by_node_id: NodeId,
    pub request_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quic_endpoint_ids: Vec<String>,
    pub actor: String,
    pub reason: String,
    pub created_at_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum MembershipRecord {
    Retirement(NodeRetirement),
    Applied {
        cluster_id: ClusterId,
        retirement_id: Uuid,
        node_id: NodeId,
    },
    Supports {
        cluster_id: ClusterId,
        node_id: NodeId,
        protocol_version: u32,
    },
}

impl MembershipRecord {
    pub fn key(&self) -> String {
        match self {
            Self::Retirement(record) => format!("retirement/{}", record.retirement_id),
            Self::Applied {
                retirement_id,
                node_id,
                ..
            } => format!("applied/{retirement_id}/{node_id}"),
            Self::Supports {
                node_id,
                protocol_version,
                ..
            } => format!("supports/{node_id}/{protocol_version}"),
        }
    }

    pub fn validate(&self, expected_cluster: ClusterId) -> Result<()> {
        let cluster_id = match self {
            Self::Retirement(record) => {
                if record.schema_version != 1
                    || record.reason.trim().is_empty()
                    || record.reason.len() > MAX_REASON_BYTES
                    || record.actor.len() > 256
                    || record
                        .hostname
                        .as_ref()
                        .is_some_and(|hostname| hostname.len() > 1024)
                    || record.quic_endpoint_ids.len() > 16
                    || record
                        .quic_endpoint_ids
                        .iter()
                        .any(|endpoint| endpoint.is_empty() || endpoint.len() > 128)
                    || record.target_node_id == record.initiated_by_node_id
                {
                    bail!("invalid retirement record");
                }
                record.cluster_id
            }
            Self::Applied { cluster_id, .. } => *cluster_id,
            Self::Supports {
                cluster_id,
                protocol_version,
                ..
            } => {
                // Capability history is durable data, independent of which wire
                // version this binary negotiates. Keep older and newer claims.
                if *protocol_version == 0 {
                    bail!("invalid membership protocol version");
                }
                *cluster_id
            }
        };
        if cluster_id != expected_cluster {
            bail!("membership record belongs to another cluster");
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct MembershipState {
    cluster_id: ClusterId,
    records: BTreeMap<String, MembershipRecord>,
    digest: String,
}

impl MembershipState {
    pub fn new(cluster_id: ClusterId) -> Self {
        Self {
            cluster_id,
            records: BTreeMap::new(),
            digest: blake3::hash(b"{}").to_hex().to_string(),
        }
    }

    /// Validate the whole batch before applying anything, including duplicates within it.
    pub fn merge(&mut self, records: &[MembershipRecord]) -> Result<bool> {
        let mut pending = BTreeMap::new();
        for record in records {
            record.validate(self.cluster_id)?;
            let key = record.key();
            if let Some(existing) = self.records.get(&key).or_else(|| pending.get(&key)) {
                if existing != record {
                    bail!("conflicting membership record {key}");
                }
            } else {
                pending.insert(key, record.clone());
            }
        }
        if pending.is_empty() {
            return Ok(false);
        }
        // Hash a canonical, sorted view before mutating the state. Each record is immutable.
        let mut merged: BTreeMap<_, _> = self.records.iter().collect();
        merged.extend(pending.iter());
        let digest = blake3::hash(&serde_json::to_vec(&merged)?)
            .to_hex()
            .to_string();
        drop(merged);
        self.records.extend(pending);
        self.digest = digest;
        Ok(true)
    }

    pub fn records(&self) -> Vec<MembershipRecord> {
        self.records.values().cloned().collect()
    }
    pub fn digest(&self) -> String {
        self.digest.clone()
    }

    fn retirement_records(&self) -> impl Iterator<Item = &NodeRetirement> {
        self.records
            .range("retirement/".to_string()..)
            .take_while(|(key, _)| key.starts_with("retirement/"))
            .filter_map(|(_, record)| match record {
                MembershipRecord::Retirement(value) => Some(value),
                _ => None,
            })
    }

    pub fn retirements(&self) -> Vec<NodeRetirement> {
        self.retirement_records().cloned().collect()
    }
    pub fn has_retirements(&self) -> bool {
        self.retirement_records().next().is_some()
    }
    pub fn peer_is_current(&self, node_id: NodeId) -> bool {
        self.retirement_records()
            .all(|record| self.applied_by(record.retirement_id, node_id))
    }
    pub fn retired_nodes(&self) -> Vec<NodeId> {
        self.retirements()
            .iter()
            .map(|record| record.target_node_id)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
    pub fn applied_by(&self, retirement_id: Uuid, node_id: NodeId) -> bool {
        self.records
            .contains_key(&format!("applied/{retirement_id}/{node_id}"))
    }
    pub fn supports(&self, node_id: NodeId) -> bool {
        self.records
            .contains_key(&format!("supports/{node_id}/{PROTOCOL_VERSION}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn retirement(cluster_id: ClusterId, target: NodeId) -> MembershipRecord {
        MembershipRecord::Retirement(NodeRetirement {
            schema_version: 1,
            retirement_id: Uuid::new_v4(),
            cluster_id,
            target_node_id: target,
            initiated_by_node_id: NodeId::new_v4(),
            request_id: Uuid::new_v4(),
            hostname: None,
            quic_endpoint_ids: Vec::new(),
            actor: "test-admin".into(),
            reason: "Disk failed permanently".into(),
            created_at_unix: 123,
        })
    }

    #[test]
    fn retirement_capability_history_preserves_versions_without_negotiating_them() {
        let cluster = ClusterId::new_v4();
        let peer = NodeId::new_v4();
        let future = MembershipRecord::Supports {
            cluster_id: cluster,
            node_id: peer,
            protocol_version: PROTOCOL_VERSION + 1,
        };
        let current = MembershipRecord::Supports {
            cluster_id: cluster,
            node_id: peer,
            protocol_version: PROTOCOL_VERSION,
        };
        let mut state = MembershipState::new(cluster);
        state.merge(&[future]).unwrap();
        assert!(
            !state.supports(peer),
            "storing a capability does not negotiate an unsupported protocol"
        );
        state.merge(&[current]).unwrap();
        assert!(state.supports(peer));
        let stored = serde_json::to_vec(&state.records()).unwrap();
        let records = serde_json::from_slice::<Vec<MembershipRecord>>(&stored).unwrap();
        let mut restored = MembershipState::new(cluster);
        restored.merge(&records).unwrap();
        assert_eq!(restored.digest(), state.digest());
        assert_eq!(restored.records().len(), 2);
        assert!(restored.supports(peer));
        assert!(
            MembershipRecord::Supports {
                cluster_id: cluster,
                node_id: peer,
                protocol_version: 0,
            }
            .validate(cluster)
            .is_err()
        );
    }

    #[test]
    fn retirement_merge_is_idempotent_commutative_and_preserves_concurrent_decisions() {
        let cluster = ClusterId::new_v4();
        let target = NodeId::new_v4();
        let a = retirement(cluster, target);
        let b = retirement(cluster, target);
        let mut left = MembershipState::new(cluster);
        assert!(left.merge(&[a.clone(), b.clone()]).unwrap());
        assert!(!left.merge(std::slice::from_ref(&a)).unwrap());
        let mut right = MembershipState::new(cluster);
        right.merge(&[b, a]).unwrap();
        assert_eq!(left.records(), right.records());
        assert_eq!(left.digest(), right.digest());
        assert_eq!(left.retired_nodes(), vec![target]);
    }

    #[test]
    fn conflicting_or_cross_cluster_batch_is_rejected_atomically() {
        let cluster = ClusterId::new_v4();
        let original = retirement(cluster, NodeId::new_v4());
        let mut state = MembershipState::new(cluster);
        state.merge(std::slice::from_ref(&original)).unwrap();
        let digest = state.digest();
        let mut conflict = original.clone();
        let MembershipRecord::Retirement(record) = &mut conflict else {
            unreachable!()
        };
        record.reason = "different payload".into();
        let next = retirement(cluster, NodeId::new_v4());
        assert!(state.merge(&[next, conflict]).is_err());
        assert_eq!(state.records(), vec![original]);
        assert_eq!(state.digest(), digest);
        assert!(
            state
                .merge(&[retirement(ClusterId::new_v4(), NodeId::new_v4())])
                .is_err()
        );
    }

    #[test]
    fn receipts_are_deduplicated_and_retirements_do_not_depend_on_origin_membership() {
        let cluster = ClusterId::new_v4();
        let peer = NodeId::new_v4();
        let event = retirement(cluster, NodeId::new_v4());
        let MembershipRecord::Retirement(record) = &event else {
            unreachable!()
        };
        let receipt = MembershipRecord::Applied {
            cluster_id: cluster,
            retirement_id: record.retirement_id,
            node_id: peer,
        };
        let mut state = MembershipState::new(cluster);
        state
            .merge(&[receipt.clone(), event.clone(), receipt])
            .unwrap();
        assert!(state.applied_by(record.retirement_id, peer));
        state
            .merge(&[retirement(cluster, record.initiated_by_node_id)])
            .unwrap();
        assert!(state.retired_nodes().contains(&record.target_node_id));
        assert!(state.applied_by(record.retirement_id, peer));
    }

    #[test]
    fn retirement_record_validation_bounds_admin_content() {
        let cluster = ClusterId::new_v4();
        for reason in ["".into(), " ".into(), "x".repeat(MAX_REASON_BYTES + 1)] {
            let mut event = retirement(cluster, NodeId::new_v4());
            let MembershipRecord::Retirement(record) = &mut event else {
                unreachable!()
            };
            record.reason = reason;
            assert!(MembershipState::new(cluster).merge(&[event]).is_err());
        }
    }
}
