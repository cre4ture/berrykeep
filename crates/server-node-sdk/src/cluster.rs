use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use common::NodeId;
use serde::{Deserialize, Serialize};
use transport_sdk::{CandidateKind, ConnectionCandidate};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Online,
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct NodeReachability {
    #[serde(default)]
    pub public_api_url: Option<String>,
    #[serde(default)]
    pub public_direct_urls: Vec<String>,
    #[serde(default)]
    pub peer_api_url: Option<String>,
    #[serde(default)]
    pub peer_direct_urls: Vec<String>,
    #[serde(default)]
    pub peer_direct_candidates: Vec<ConnectionCandidate>,
    #[serde(default)]
    pub relay_required: bool,
}

impl NodeReachability {
    pub fn public_api_urls(&self) -> Vec<&str> {
        collect_reachability_urls(self.public_api_url.as_deref(), &self.public_direct_urls)
    }

    pub fn peer_api_urls(&self) -> Vec<&str> {
        collect_reachability_urls(self.peer_api_url.as_deref(), &self.peer_direct_urls)
    }

    pub fn has_peer_transport(&self) -> bool {
        self.peer_direct_candidates.iter().any(|candidate| {
            matches!(
                candidate.kind,
                CandidateKind::DirectHttps
                    | CandidateKind::DirectQuic
                    | CandidateKind::ServerReflexive
            )
        }) || !self.peer_api_urls().is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct NodeCapabilities {
    #[serde(default)]
    pub public_api: bool,
    #[serde(default)]
    pub peer_api: bool,
    #[serde(default)]
    pub relay_tunnel: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeStorageStatsSummary {
    pub collected_at_unix: u64,
    pub latest_snapshot_id: Option<String>,
    pub latest_snapshot_created_at_unix: Option<u64>,
    pub latest_snapshot_object_count: usize,
    pub chunk_store_bytes: u64,
    pub manifest_store_bytes: u64,
    pub metadata_db_bytes: u64,
    pub media_cache_bytes: u64,
    pub latest_snapshot_logical_bytes: u64,
    pub latest_snapshot_unique_chunk_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeDescriptor {
    pub node_id: NodeId,
    /// Descriptive operating-system host name. The UUID remains the node's
    /// unique identity and is the only value used for cluster operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
    /// Last known version reported by this server node. It is optional for
    /// compatibility with nodes that predate version metadata distribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub software_version: Option<String>,
    pub reachability: NodeReachability,
    pub capabilities: NodeCapabilities,
    pub labels: HashMap<String, String>,
    pub capacity_bytes: u64,
    pub free_bytes: u64,
    #[serde(default)]
    pub storage_stats: Option<NodeStorageStatsSummary>,
    pub last_heartbeat_unix: u64,
    pub status: NodeStatus,
}

impl NodeDescriptor {
    pub fn public_api_url(&self) -> Option<&str> {
        self.reachability.public_api_urls().into_iter().next()
    }

    pub fn public_api_urls(&self) -> Vec<&str> {
        self.reachability.public_api_urls()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn peer_api_url(&self) -> Option<&str> {
        self.reachability.peer_api_urls().into_iter().next()
    }

    pub fn peer_api_urls(&self) -> Vec<&str> {
        self.reachability.peer_api_urls()
    }

    pub fn relay_required(&self) -> bool {
        self.reachability.relay_required
    }

    pub fn relay_capable(&self) -> bool {
        self.capabilities.relay_tunnel
    }
}

fn collect_reachability_urls<'a>(primary: Option<&'a str>, urls: &'a [String]) -> Vec<&'a str> {
    let mut seen = HashSet::new();
    let mut normalized = Vec::new();

    if let Some(primary) = primary.map(str::trim).filter(|value| !value.is_empty())
        && seen.insert(primary.to_string())
    {
        normalized.push(primary);
    }

    for value in urls {
        let Some(value) = value
            .as_str()
            .trim()
            .strip_suffix('/')
            .or_else(|| Some(value.as_str().trim()))
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        if seen.insert(value.to_string()) {
            normalized.push(value);
        }
    }

    normalized
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationPolicy {
    pub replication_factor: usize,
    pub min_distinct_labels: HashMap<String, usize>,
    pub accepted_over_replication_items: usize,
}

impl Default for ReplicationPolicy {
    fn default() -> Self {
        let mut min_distinct_labels = HashMap::new();
        min_distinct_labels.insert("dc".to_string(), 1);
        min_distinct_labels.insert("rack".to_string(), 1);

        Self {
            replication_factor: 3,
            min_distinct_labels,
            accepted_over_replication_items: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReplicationCleanupOption {
    None,
    DeferredWithinTolerance,
    Recommended,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementDecision {
    pub key: String,
    pub selected_nodes: Vec<NodeId>,
    pub replication_factor: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicationPlanItem {
    pub key: String,
    pub desired_nodes: Vec<NodeId>,
    pub current_nodes: Vec<NodeId>,
    pub missing_nodes: Vec<NodeId>,
    pub extra_nodes: Vec<NodeId>,
    pub cleanup_option: ReplicationCleanupOption,
    pub deferred_extra_nodes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicationPlan {
    pub generated_at_unix: u64,
    pub under_replicated: usize,
    pub over_replicated: usize,
    pub cleanup_deferred_items: usize,
    pub cleanup_deferred_extra_nodes: usize,
    pub items: Vec<ReplicationPlanItem>,
}

#[derive(Debug, Clone)]
pub(crate) struct ReplicationPlanSnapshot {
    retired_nodes: Arc<RwLock<HashSet<NodeId>>>,
    keys: Vec<String>,
    policy: ReplicationPolicy,
    nodes: HashMap<NodeId, NodeDescriptor>,
    current_replicas_by_key: HashMap<String, HashSet<NodeId>>,
}

/// Topology captured while holding the cluster lock, with live retirement exclusions. Callers that
/// need many placement decisions can release the lock before rendezvous
/// scoring, sorting, and label-constraint evaluation.
#[derive(Debug, Clone)]
pub(crate) struct PlacementSnapshot {
    retired_nodes: Arc<RwLock<HashSet<NodeId>>>,
    policy: ReplicationPolicy,
    nodes: HashMap<NodeId, NodeDescriptor>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterSummary {
    pub local_node_id: NodeId,
    pub local_node_retired: bool,
    pub membership_ready: bool,
    #[serde(default)]
    pub pending_membership_nodes: Vec<NodeId>,
    pub total_nodes: usize,
    pub online_nodes: usize,
    pub offline_nodes: usize,
    pub policy: ReplicationPolicy,
}

pub struct ClusterService {
    pending_nodes: HashMap<NodeId, NodeDescriptor>,
    retired_nodes: Arc<RwLock<HashSet<NodeId>>>,
    local_node: NodeId,
    heartbeat_timeout_secs: u64,
    policy: ReplicationPolicy,
    nodes: HashMap<NodeId, NodeDescriptor>,
    replicas_by_key: HashMap<String, HashSet<NodeId>>,
    available_by_key: HashMap<String, HashSet<NodeId>>,
    replica_subjects_by_node: HashMap<NodeId, HashSet<String>>,
    available_subjects_by_node: HashMap<NodeId, HashSet<String>>,
}

impl ClusterService {
    pub fn new(local_node: NodeId, policy: ReplicationPolicy, heartbeat_timeout_secs: u64) -> Self {
        Self {
            pending_nodes: HashMap::new(),
            retired_nodes: Arc::new(RwLock::new(HashSet::new())),
            local_node,
            heartbeat_timeout_secs,
            policy,
            nodes: HashMap::new(),
            replicas_by_key: HashMap::new(),
            available_by_key: HashMap::new(),
            replica_subjects_by_node: HashMap::new(),
            available_subjects_by_node: HashMap::new(),
        }
    }

    fn insert_subject_membership(
        subjects_by_key: &mut HashMap<String, HashSet<NodeId>>,
        subjects_by_node: &mut HashMap<NodeId, HashSet<String>>,
        subject: String,
        node_id: NodeId,
    ) -> bool {
        let inserted = subjects_by_key
            .entry(subject.clone())
            .or_default()
            .insert(node_id);
        subjects_by_node.entry(node_id).or_default().insert(subject) || inserted
    }

    fn remove_subject_membership(
        subjects_by_key: &mut HashMap<String, HashSet<NodeId>>,
        subjects_by_node: &mut HashMap<NodeId, HashSet<String>>,
        subject: &str,
        node_id: NodeId,
    ) -> bool {
        let (changed, remove_subject_entry) = match subjects_by_key.get_mut(subject) {
            Some(nodes) => {
                let changed = nodes.remove(&node_id);
                let remove_subject_entry = nodes.is_empty();
                (changed, remove_subject_entry)
            }
            None => (false, false),
        };
        if remove_subject_entry {
            subjects_by_key.remove(subject);
        }

        if let Some(subjects) = subjects_by_node.get_mut(&node_id) {
            subjects.remove(subject);
            if subjects.is_empty() {
                subjects_by_node.remove(&node_id);
            }
        }

        changed
    }

    fn node_descriptor_changed_for_persistence(
        existing: &NodeDescriptor,
        candidate: &NodeDescriptor,
    ) -> bool {
        existing.node_id != candidate.node_id
            || existing.hostname != candidate.hostname
            || existing.software_version != candidate.software_version
            || existing.reachability != candidate.reachability
            || existing.capabilities != candidate.capabilities
            || existing.labels != candidate.labels
    }

    pub fn is_retired(&self, node_id: NodeId) -> bool {
        self.retired_nodes
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .contains(&node_id)
    }

    pub fn retire_node(&mut self, node_id: NodeId) {
        self.retired_nodes
            .write()
            .unwrap_or_else(|err| err.into_inner())
            .insert(node_id);
        self.remove_node(node_id);
    }

    pub fn register_node(&mut self, mut descriptor: NodeDescriptor) -> bool {
        if self.is_retired(descriptor.node_id) {
            return false;
        }
        if let Some(existing) = self
            .nodes
            .get(&descriptor.node_id)
            .or_else(|| self.pending_nodes.get(&descriptor.node_id))
            && descriptor.storage_stats.is_none()
        {
            descriptor.storage_stats = existing.storage_stats.clone();
        }
        let changed = self
            .nodes
            .get(&descriptor.node_id)
            .or_else(|| self.pending_nodes.get(&descriptor.node_id))
            .is_none_or(|existing| {
                Self::node_descriptor_changed_for_persistence(existing, &descriptor)
            });
        descriptor.last_heartbeat_unix = unix_ts();
        descriptor.status = NodeStatus::Online;
        if !self.nodes.contains_key(&descriptor.node_id)
            && (self.pending_nodes.contains_key(&descriptor.node_id)
                || (descriptor.node_id != self.local_node
                    && !self
                        .retired_nodes
                        .read()
                        .unwrap_or_else(|err| err.into_inner())
                        .is_empty()))
        {
            self.pending_nodes.insert(descriptor.node_id, descriptor);
        } else {
            self.pending_nodes.remove(&descriptor.node_id);
            self.nodes.insert(descriptor.node_id, descriptor);
        }
        changed
    }

    pub fn import_nodes(&mut self, descriptors: Vec<NodeDescriptor>) {
        for mut descriptor in descriptors {
            if self.is_retired(descriptor.node_id) {
                continue;
            }
            if descriptor.node_id != self.local_node {
                descriptor.status = NodeStatus::Offline;
            }
            if descriptor.node_id != self.local_node
                && !self
                    .retired_nodes
                    .read()
                    .unwrap_or_else(|err| err.into_inner())
                    .is_empty()
            {
                self.nodes.remove(&descriptor.node_id);
                self.pending_nodes.insert(descriptor.node_id, descriptor);
            } else {
                self.pending_nodes.remove(&descriptor.node_id);
                self.nodes.insert(descriptor.node_id, descriptor);
            }
        }
    }

    pub fn peer_candidates(&self) -> Vec<NodeDescriptor> {
        let mut nodes: Vec<_> = self
            .nodes
            .values()
            .chain(self.pending_nodes.values())
            .cloned()
            .collect();
        nodes.sort_by_key(|node| node.node_id);
        nodes
    }

    /// Descriptor metadata is available before membership admission. Distribution
    /// must continue to use `node` and `list_nodes`, which only expose admitted nodes.
    pub fn peer_candidate(&self, node_id: NodeId) -> Option<&NodeDescriptor> {
        self.nodes
            .get(&node_id)
            .or_else(|| self.pending_nodes.get(&node_id))
    }

    fn peer_candidate_mut(&mut self, node_id: NodeId) -> Option<&mut NodeDescriptor> {
        self.nodes
            .get_mut(&node_id)
            .or_else(|| self.pending_nodes.get_mut(&node_id))
    }

    pub fn membership_ready(&self) -> bool {
        self.nodes.contains_key(&self.local_node)
    }

    pub fn require_membership_sync(&mut self, node_id: NodeId) {
        if let Some(node) = self.nodes.remove(&node_id) {
            self.pending_nodes.insert(node_id, node);
        }
    }

    pub fn mark_membership_synced(&mut self, node_id: NodeId) {
        if self.is_retired(node_id) {
            return;
        }
        if let Some(mut node) = self.pending_nodes.remove(&node_id) {
            node.status = NodeStatus::Online;
            node.last_heartbeat_unix = unix_ts();
            self.nodes.insert(node_id, node);
        } else if let Some(node) = self.nodes.get_mut(&node_id) {
            node.status = NodeStatus::Online;
            node.last_heartbeat_unix = unix_ts();
        }
    }

    pub fn retirement_impact(&self, node_id: NodeId) -> (usize, usize) {
        let subjects: HashSet<_> = self
            .replica_subjects_by_node
            .get(&node_id)
            .into_iter()
            .flatten()
            .chain(
                self.available_subjects_by_node
                    .get(&node_id)
                    .into_iter()
                    .flatten(),
            )
            .collect();
        let without_online_source = subjects
            .iter()
            .filter(|subject| {
                !self
                    .available_by_key
                    .get(**subject)
                    .into_iter()
                    .flatten()
                    .any(|other| {
                        *other != node_id
                            && self
                                .nodes
                                .get(other)
                                .is_some_and(|node| node.status == NodeStatus::Online)
                    })
            })
            .count();
        (subjects.len(), without_online_source)
    }

    pub fn remove_node(&mut self, node_id: NodeId) -> bool {
        let removed =
            self.nodes.remove(&node_id).is_some() | self.pending_nodes.remove(&node_id).is_some();

        if let Some(subjects) = self.replica_subjects_by_node.remove(&node_id) {
            for subject in subjects {
                let remove_subject_entry =
                    if let Some(nodes) = self.replicas_by_key.get_mut(&subject) {
                        nodes.remove(&node_id);
                        nodes.is_empty()
                    } else {
                        false
                    };
                if remove_subject_entry {
                    self.replicas_by_key.remove(&subject);
                }
            }
        }
        if let Some(subjects) = self.available_subjects_by_node.remove(&node_id) {
            for subject in subjects {
                let remove_subject_entry =
                    if let Some(nodes) = self.available_by_key.get_mut(&subject) {
                        nodes.remove(&node_id);
                        nodes.is_empty()
                    } else {
                        false
                    };
                if remove_subject_entry {
                    self.available_by_key.remove(&subject);
                }
            }
        }

        removed
    }

    pub fn touch_heartbeat(
        &mut self,
        node_id: NodeId,
        free_bytes: Option<u64>,
        capacity_bytes: Option<u64>,
        storage_stats: Option<NodeStorageStatsSummary>,
        labels: Option<HashMap<String, String>>,
        software_version: Option<String>,
    ) -> bool {
        if let Some(node) = self
            .nodes
            .get_mut(&node_id)
            .or_else(|| self.pending_nodes.get_mut(&node_id))
        {
            node.last_heartbeat_unix = unix_ts();
            node.status = NodeStatus::Online;
            if let Some(free) = free_bytes {
                node.free_bytes = free;
            }
            if let Some(capacity) = capacity_bytes {
                node.capacity_bytes = capacity;
            }
            if let Some(storage_stats) = storage_stats {
                node.storage_stats = Some(storage_stats);
            }
            if let Some(labels) = labels {
                node.labels = labels;
            }
            if let Some(software_version) = software_version {
                node.software_version = Some(software_version);
            }
            true
        } else {
            false
        }
    }

    pub fn update_node_storage(
        &mut self,
        node_id: NodeId,
        free_bytes: u64,
        capacity_bytes: u64,
        storage_stats: Option<NodeStorageStatsSummary>,
    ) -> bool {
        if let Some(node) = self.peer_candidate_mut(node_id) {
            node.free_bytes = free_bytes;
            node.capacity_bytes = capacity_bytes;
            if let Some(storage_stats) = storage_stats {
                node.storage_stats = Some(storage_stats);
            }
            true
        } else {
            false
        }
    }

    pub fn update_node_storage_stats(
        &mut self,
        node_id: NodeId,
        storage_stats: NodeStorageStatsSummary,
    ) -> bool {
        if let Some(node) = self.peer_candidate_mut(node_id) {
            node.storage_stats = Some(storage_stats);
            true
        } else {
            false
        }
    }

    pub fn list_nodes(&self) -> Vec<NodeDescriptor> {
        let mut nodes: Vec<_> = self.nodes.values().cloned().collect();
        nodes.sort_by_key(|node| node.node_id);
        nodes
    }

    pub fn node(&self, node_id: NodeId) -> Option<&NodeDescriptor> {
        self.nodes.get(&node_id)
    }

    pub fn export_nodes(&self) -> Vec<NodeDescriptor> {
        self.peer_candidates()
    }

    pub fn summary(&self) -> ClusterSummary {
        let online_nodes = self
            .nodes
            .values()
            .filter(|node| node.status == NodeStatus::Online)
            .count();

        let mut pending_membership_nodes: Vec<_> = self.pending_nodes.keys().copied().collect();
        pending_membership_nodes.sort();
        ClusterSummary {
            local_node_id: self.local_node,
            local_node_retired: self.is_retired(self.local_node),
            membership_ready: self.membership_ready(),
            pending_membership_nodes,
            total_nodes: self.nodes.len() + self.pending_nodes.len(),
            online_nodes,
            offline_nodes: (self.nodes.len() + self.pending_nodes.len())
                .saturating_sub(online_nodes),
            policy: self.policy.clone(),
        }
    }

    pub fn metadata_commit_quorum_size(&self) -> usize {
        let total = self.nodes.len() + self.pending_nodes.len();
        if total == 0 {
            return 0;
        }
        (total / 2) + 1
    }

    pub fn has_metadata_commit_quorum(&self) -> bool {
        if self.pending_nodes.contains_key(&self.local_node) {
            return false;
        }
        let required = self.metadata_commit_quorum_size();
        if required == 0 {
            return false;
        }

        let online = self
            .nodes
            .values()
            .filter(|node| node.status == NodeStatus::Online)
            .count();

        online >= required
    }

    pub fn update_health_and_detect_offline_transition(&mut self) -> bool {
        let now = unix_ts();
        let mut changed_to_offline = false;

        for node in self
            .nodes
            .values_mut()
            .chain(self.pending_nodes.values_mut())
        {
            if node.node_id == self.local_node {
                node.status = NodeStatus::Online;
                continue;
            }

            let stale = now.saturating_sub(node.last_heartbeat_unix) > self.heartbeat_timeout_secs;
            if stale && node.status != NodeStatus::Offline {
                node.status = NodeStatus::Offline;
                changed_to_offline = true;
            }
        }

        changed_to_offline
    }

    pub fn note_replica(&mut self, key: impl Into<String>, node_id: NodeId) -> bool {
        if self.is_retired(node_id) {
            return false;
        }
        let key = key.into();
        let replica_inserted = Self::insert_subject_membership(
            &mut self.replicas_by_key,
            &mut self.replica_subjects_by_node,
            key.clone(),
            node_id,
        );
        let available_inserted = Self::insert_subject_membership(
            &mut self.available_by_key,
            &mut self.available_subjects_by_node,
            key,
            node_id,
        );
        replica_inserted || available_inserted
    }

    pub fn replace_node_available_view(&mut self, node_id: NodeId, subjects: &[String]) -> bool {
        if self.is_retired(node_id) {
            return false;
        }
        let desired_subjects: HashSet<String> = subjects.iter().cloned().collect();
        let current_subjects = self
            .available_subjects_by_node
            .get(&node_id)
            .cloned()
            .unwrap_or_default();

        if current_subjects == desired_subjects {
            return false;
        }

        let mut changed = false;

        for subject in current_subjects.difference(&desired_subjects) {
            changed |= Self::remove_subject_membership(
                &mut self.available_by_key,
                &mut self.available_subjects_by_node,
                subject,
                node_id,
            );
        }

        for subject in desired_subjects.difference(&current_subjects) {
            changed |= Self::insert_subject_membership(
                &mut self.available_by_key,
                &mut self.available_subjects_by_node,
                subject.clone(),
                node_id,
            );
        }

        changed
    }

    pub fn reconcile_node_subjects(&mut self, node_id: NodeId, subjects: &[String]) -> bool {
        if self.is_retired(node_id) {
            return false;
        }
        let desired_subjects: HashSet<String> = subjects.iter().cloned().collect();
        let desired_base_keys: HashSet<String> = desired_subjects
            .iter()
            .map(|subject| replication_placement_key(subject).to_string())
            .collect();
        let current_replica_subjects = self
            .replica_subjects_by_node
            .get(&node_id)
            .cloned()
            .unwrap_or_default();
        let mut changed = self.replace_node_available_view(node_id, subjects);

        for subject in current_replica_subjects {
            let preserve_historical_version_claim = is_versioned_replication_subject(&subject)
                && desired_base_keys.contains(replication_placement_key(&subject));
            if !desired_subjects.contains(&subject) && !preserve_historical_version_claim {
                changed |= Self::remove_subject_membership(
                    &mut self.replicas_by_key,
                    &mut self.replica_subjects_by_node,
                    &subject,
                    node_id,
                );
            }
        }

        for subject in desired_subjects {
            changed |= Self::insert_subject_membership(
                &mut self.replicas_by_key,
                &mut self.replica_subjects_by_node,
                subject,
                node_id,
            );
        }

        changed
    }

    /// Restores durable source hints separately from the last advertised
    /// availability view. Historical source hints must survive restart without
    /// becoming current durability claims again.
    pub fn import_replica_views(
        &mut self,
        replicas: HashMap<String, Vec<NodeId>>,
        available: HashMap<String, Vec<NodeId>>,
    ) {
        self.replicas_by_key.clear();
        self.available_by_key.clear();
        self.replica_subjects_by_node.clear();
        self.available_subjects_by_node.clear();

        // Older stores have no durable availability view. Leave it empty until
        // peers publish fresh state: replica hints include offline and
        // historical sources, neither of which can satisfy current durability.
        for (key, nodes) in replicas {
            for node_id in nodes {
                if self.is_retired(node_id) {
                    continue;
                }
                Self::insert_subject_membership(
                    &mut self.replicas_by_key,
                    &mut self.replica_subjects_by_node,
                    key.clone(),
                    node_id,
                );
            }
        }
        for (key, nodes) in available {
            for node_id in nodes {
                if self.is_retired(node_id) {
                    continue;
                }
                Self::insert_subject_membership(
                    &mut self.available_by_key,
                    &mut self.available_subjects_by_node,
                    key.clone(),
                    node_id,
                );
            }
        }
    }

    pub fn export_replicas_by_key(&self) -> HashMap<String, Vec<NodeId>> {
        self.replicas_by_key
            .iter()
            .map(|(key, nodes)| {
                let mut ordered: Vec<NodeId> = nodes.iter().copied().collect();
                ordered.sort();
                (key.clone(), ordered)
            })
            .collect()
    }

    pub fn export_available_by_key(&self) -> HashMap<String, Vec<NodeId>> {
        self.available_by_key
            .iter()
            .map(|(key, nodes)| {
                let mut ordered: Vec<NodeId> = nodes.iter().copied().collect();
                ordered.sort();
                (key.clone(), ordered)
            })
            .collect()
    }

    #[cfg(test)]
    pub fn known_replication_subjects(&self) -> Vec<String> {
        let mut subjects = self
            .replicas_by_key
            .keys()
            .chain(self.available_by_key.keys())
            .cloned()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        subjects.sort();
        subjects
    }

    fn current_replica_nodes_for_subject(&self, key: &str) -> HashSet<NodeId> {
        // Remembered historical claims remain useful for source discovery, but
        // only a current availability claim can satisfy a durability obligation.
        // Keep that claim while its peer is temporarily offline: placement itself
        // already excludes offline targets, and dropping the claim here would
        // turn a restart into an immediate backfill/cleanup cycle.
        self.available_by_key
            .get(key)
            .into_iter()
            .flatten()
            .copied()
            .filter(|node_id| !self.pending_nodes.contains_key(node_id))
            .collect()
    }

    #[allow(dead_code)]
    pub fn replica_nodes_for_subject(&self, key: &str) -> Vec<NodeDescriptor> {
        let Some(node_ids) = self.replicas_by_key.get(key) else {
            return Vec::new();
        };

        let mut nodes = node_ids
            .iter()
            .filter_map(|node_id| self.nodes.get(node_id).cloned())
            .filter(|node| node.status == NodeStatus::Online)
            .collect::<Vec<_>>();
        nodes.sort_by_key(|node| node.node_id);
        nodes
    }

    pub fn available_nodes_for_subject(&self, key: &str) -> Vec<NodeDescriptor> {
        let Some(node_ids) = self.available_by_key.get(key) else {
            return Vec::new();
        };

        let mut nodes = node_ids
            .iter()
            .filter_map(|node_id| self.nodes.get(node_id).cloned())
            .filter(|node| node.status == NodeStatus::Online)
            .collect::<Vec<_>>();
        nodes.sort_by_key(|node| node.node_id);
        nodes
    }

    #[allow(dead_code)]
    pub fn subjects_for_node(&self, node_id: NodeId) -> Vec<String> {
        let mut subjects = self
            .replica_subjects_by_node
            .get(&node_id)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect::<Vec<_>>();
        subjects.sort();
        subjects
    }

    pub fn available_subjects_for_node(&self, node_id: NodeId) -> Vec<String> {
        let mut subjects = self
            .available_subjects_by_node
            .get(&node_id)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect::<Vec<_>>();
        subjects.sort();
        subjects
    }

    pub fn remove_replica(&mut self, key: &str, node_id: NodeId) {
        Self::remove_subject_membership(
            &mut self.replicas_by_key,
            &mut self.replica_subjects_by_node,
            key,
            node_id,
        );
    }

    pub fn remove_available(&mut self, key: &str, node_id: NodeId) {
        Self::remove_subject_membership(
            &mut self.available_by_key,
            &mut self.available_subjects_by_node,
            key,
            node_id,
        );
    }

    pub fn placement_for_key(&self, key: &str) -> PlacementDecision {
        let placement_key = replication_placement_key(key);
        let selected_nodes = if self.pending_nodes.contains_key(&self.local_node) {
            Vec::new()
        } else {
            select_nodes_by_rendezvous(placement_key, &self.nodes, &self.policy)
        };
        PlacementDecision {
            key: key.to_string(),
            selected_nodes,
            replication_factor: self.policy.replication_factor,
        }
    }

    pub(crate) fn placement_snapshot(&self) -> PlacementSnapshot {
        PlacementSnapshot {
            retired_nodes: self.retired_nodes.clone(),
            policy: self.policy.clone(),
            nodes: if self.pending_nodes.contains_key(&self.local_node) {
                HashMap::new()
            } else {
                self.nodes.clone()
            },
        }
    }

    pub fn replication_plan(&self, keys: &[String]) -> ReplicationPlan {
        self.replication_plan_snapshot(keys).plan()
    }

    pub fn replication_plan_snapshot(&self, keys: &[String]) -> ReplicationPlanSnapshot {
        let current_replicas_by_key = keys
            .iter()
            .map(|key| {
                (
                    key.clone(),
                    if self.pending_nodes.contains_key(&self.local_node) {
                        HashSet::new()
                    } else {
                        self.current_replica_nodes_for_subject(key)
                    },
                )
            })
            .collect();

        ReplicationPlanSnapshot {
            retired_nodes: self.retired_nodes.clone(),
            keys: keys.to_vec(),
            policy: self.policy.clone(),
            nodes: if self.pending_nodes.contains_key(&self.local_node) {
                HashMap::new()
            } else {
                self.nodes.clone()
            },
            current_replicas_by_key,
        }
    }
}

impl PlacementSnapshot {
    pub(crate) fn placement_for_key_with_offline_grace(
        &self,
        key: &str,
        now_unix: u64,
        offline_grace_secs: u64,
    ) -> PlacementDecision {
        let placement_key = replication_placement_key(key);
        PlacementDecision {
            key: key.to_string(),
            selected_nodes: select_nodes_by_rendezvous_matching(
                placement_key,
                &self.nodes,
                &self.policy,
                |node| {
                    !self
                        .retired_nodes
                        .read()
                        .unwrap_or_else(|err| err.into_inner())
                        .contains(&node.node_id)
                        && (node.status == NodeStatus::Online
                            || now_unix.saturating_sub(node.last_heartbeat_unix)
                                <= offline_grace_secs)
                },
            ),
            replication_factor: self.policy.replication_factor,
        }
    }
}

impl ReplicationPlanSnapshot {
    pub fn plan(&self) -> ReplicationPlan {
        let retired = self
            .retired_nodes
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        let nodes = self
            .nodes
            .iter()
            .filter(|(id, _)| !retired.contains(id))
            .map(|(id, node)| (*id, node.clone()))
            .collect();
        let mut items = Vec::new();
        let mut remaining_tolerated_extra = self.policy.accepted_over_replication_items;

        for key in &self.keys {
            let placement_key = replication_placement_key(key);
            let desired_nodes = select_nodes_by_rendezvous(placement_key, &nodes, &self.policy);
            let desired_set: HashSet<_> = desired_nodes.iter().copied().collect();
            let target_replica_count = desired_nodes.len();

            let empty_current_set = HashSet::new();
            let current_set = self
                .current_replicas_by_key
                .get(key)
                .unwrap_or(&empty_current_set);
            let current_set: HashSet<_> = current_set
                .iter()
                .copied()
                .filter(|id| !retired.contains(id))
                .collect();
            let mut current_nodes: Vec<_> = current_set.iter().copied().collect();
            current_nodes.sort();

            let needed_replicas = target_replica_count.saturating_sub(current_set.len());
            let missing_nodes: Vec<_> = desired_nodes
                .iter()
                .copied()
                .filter(|node_id| !current_set.contains(node_id))
                .take(needed_replicas)
                .collect();

            let raw_extra_nodes = if current_set.len() > target_replica_count {
                let mut extra_nodes: Vec<_> = current_set
                    .difference(&desired_set)
                    .copied()
                    .filter(|node_id| {
                        // Remembered offline peers should not trigger cleanup pressure.
                        // Once they are online again, or explicitly forgotten, planning
                        // will naturally reconsider them.
                        self.nodes
                            .get(node_id)
                            .map(|node| node.status == NodeStatus::Online)
                            .unwrap_or(true)
                    })
                    .collect();
                extra_nodes.sort_by_key(|node_id| {
                    self.nodes
                        .get(node_id)
                        .map(|node| node.free_bytes)
                        .unwrap_or(0)
                });
                extra_nodes
            } else {
                Vec::new()
            };

            let deferred_extra_nodes = raw_extra_nodes.len().min(remaining_tolerated_extra);
            remaining_tolerated_extra =
                remaining_tolerated_extra.saturating_sub(deferred_extra_nodes);
            let planned_extra_nodes = raw_extra_nodes.len().saturating_sub(deferred_extra_nodes);
            let extra_nodes = raw_extra_nodes
                .into_iter()
                .take(planned_extra_nodes)
                .collect::<Vec<_>>();
            let cleanup_option = if !extra_nodes.is_empty() {
                ReplicationCleanupOption::Recommended
            } else if deferred_extra_nodes > 0 {
                ReplicationCleanupOption::DeferredWithinTolerance
            } else {
                ReplicationCleanupOption::None
            };

            if !missing_nodes.is_empty() || !extra_nodes.is_empty() || deferred_extra_nodes > 0 {
                items.push(ReplicationPlanItem {
                    key: key.clone(),
                    desired_nodes,
                    current_nodes,
                    missing_nodes,
                    extra_nodes,
                    cleanup_option,
                    deferred_extra_nodes,
                });
            }
        }

        let under_replicated = items
            .iter()
            .filter(|item| !item.missing_nodes.is_empty())
            .count();
        let over_replicated = items
            .iter()
            .filter(|item| !item.extra_nodes.is_empty())
            .count();
        let cleanup_deferred_items = items
            .iter()
            .filter(|item| item.deferred_extra_nodes > 0)
            .count();
        let cleanup_deferred_extra_nodes = items.iter().map(|item| item.deferred_extra_nodes).sum();

        ReplicationPlan {
            generated_at_unix: unix_ts(),
            under_replicated,
            over_replicated,
            cleanup_deferred_items,
            cleanup_deferred_extra_nodes,
            items,
        }
    }

    pub fn into_plan_and_nodes(self) -> (ReplicationPlan, Vec<NodeDescriptor>) {
        let plan = self.plan();
        let retired = self
            .retired_nodes
            .read()
            .unwrap_or_else(|err| err.into_inner());
        let mut nodes: Vec<_> = self
            .nodes
            .into_values()
            .filter(|node| !retired.contains(&node.node_id))
            .collect();
        nodes.sort_by_key(|node| node.node_id);
        (plan, nodes)
    }
}

fn select_nodes_by_rendezvous(
    key: &str,
    nodes: &HashMap<NodeId, NodeDescriptor>,
    policy: &ReplicationPolicy,
) -> Vec<NodeId> {
    select_nodes_by_rendezvous_matching(key, nodes, policy, |node| {
        node.status == NodeStatus::Online
    })
}

fn select_nodes_by_rendezvous_matching(
    key: &str,
    nodes: &HashMap<NodeId, NodeDescriptor>,
    policy: &ReplicationPolicy,
    eligible: impl Fn(&NodeDescriptor) -> bool,
) -> Vec<NodeId> {
    let mut ranked: Vec<(NodeId, u64)> = nodes
        .values()
        .filter(|node| eligible(node))
        .map(|node| {
            let score = rendezvous_score(key, node.node_id);
            (node.node_id, score)
        })
        .collect();

    ranked.sort_by_key(|entry| std::cmp::Reverse(entry.1));

    let mut selected = Vec::<NodeId>::new();
    let mut seen_label_values: HashMap<String, HashSet<String>> = HashMap::new();

    for (node_id, _) in &ranked {
        if selected.len() >= policy.replication_factor {
            break;
        }

        let node = match nodes.get(node_id) {
            Some(node) => node,
            None => continue,
        };

        let helps_constraint = policy
            .min_distinct_labels
            .iter()
            .any(|(label_key, min_needed)| {
                let current_count = seen_label_values
                    .get(label_key)
                    .map(HashSet::len)
                    .unwrap_or(0);

                if current_count >= *min_needed {
                    return false;
                }

                let value = node
                    .labels
                    .get(label_key)
                    .cloned()
                    .unwrap_or_else(|| "_unknown".to_string());
                !seen_label_values
                    .get(label_key)
                    .map(|values| values.contains(&value))
                    .unwrap_or(false)
            });

        if helps_constraint || selected.len() < policy.min_distinct_labels.len() {
            selected.push(*node_id);
            for label_key in policy.min_distinct_labels.keys() {
                let value = node
                    .labels
                    .get(label_key)
                    .cloned()
                    .unwrap_or_else(|| "_unknown".to_string());
                seen_label_values
                    .entry(label_key.clone())
                    .or_default()
                    .insert(value);
            }
        }
    }

    if selected.len() < policy.replication_factor {
        for (node_id, _) in ranked {
            if selected.len() >= policy.replication_factor {
                break;
            }
            if !selected.contains(&node_id) {
                selected.push(node_id);
            }
        }
    }

    selected
}

pub(crate) fn replication_placement_key(key: &str) -> &str {
    key.split_once("@ver-").map(|(base, _)| base).unwrap_or(key)
}

fn is_versioned_replication_subject(key: &str) -> bool {
    key.split_once("@ver-").is_some()
}

fn rendezvous_score(key: &str, node_id: NodeId) -> u64 {
    let seed = format!("{key}:{node_id}");
    let hash = blake3::hash(seed.as_bytes());
    let bytes = hash.as_bytes();

    u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

fn unix_ts() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_node(id: NodeId, dc: &str, rack: &str, free_bytes: u64) -> NodeDescriptor {
        let mut labels = HashMap::new();
        labels.insert("dc".to_string(), dc.to_string());
        labels.insert("rack".to_string(), rack.to_string());

        NodeDescriptor {
            node_id: id,
            hostname: None,
            software_version: None,
            reachability: NodeReachability {
                public_api_url: Some(format!("http://{id}")),
                public_direct_urls: vec![format!("http://{id}")],
                peer_api_url: Some(format!("https://{id}")),
                peer_direct_urls: vec![format!("https://{id}")],
                peer_direct_candidates: vec![ConnectionCandidate {
                    kind: transport_sdk::CandidateKind::DirectHttps,
                    endpoint: format!("https://{id}"),
                    rtt_ms: None,
                    transport_hints: None,
                }],
                relay_required: false,
            },
            capabilities: NodeCapabilities {
                public_api: true,
                peer_api: true,
                relay_tunnel: false,
            },
            labels,
            capacity_bytes: 1_000,
            free_bytes,
            storage_stats: None,
            last_heartbeat_unix: unix_ts(),
            status: NodeStatus::Online,
        }
    }

    fn sample_storage_stats(chunk_store_bytes: u64) -> NodeStorageStatsSummary {
        NodeStorageStatsSummary {
            collected_at_unix: 100,
            latest_snapshot_id: Some("snapshot-a".to_string()),
            latest_snapshot_created_at_unix: Some(90),
            latest_snapshot_object_count: 3,
            chunk_store_bytes,
            manifest_store_bytes: 20,
            metadata_db_bytes: 30,
            media_cache_bytes: 40,
            latest_snapshot_logical_bytes: 50,
            latest_snapshot_unique_chunk_bytes: 60,
        }
    }

    #[test]
    fn placement_is_deterministic_for_same_key_and_topology() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-a", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-b", "rack-7", 700));

        let p1 = svc.placement_for_key("alpha");
        let p2 = svc.placement_for_key("alpha");
        assert_eq!(p1.selected_nodes, p2.selected_nodes);
    }

    #[test]
    fn placement_snapshot_matches_live_service_for_retained_subjects() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        for (dc, rack) in [("dc-a", "rack-1"), ("dc-a", "rack-2"), ("dc-b", "rack-7")] {
            svc.register_node(mk_node(NodeId::new_v4(), dc, rack, 900));
        }

        let snapshot = svc.placement_snapshot();
        for subject in [
            "current.bin",
            "current.bin@ver-001",
            "cas-manifest:immutable-history",
        ] {
            assert_eq!(
                snapshot
                    .placement_for_key_with_offline_grace(subject, unix_ts(), 0)
                    .selected_nodes,
                svc.placement_for_key(subject).selected_nodes,
            );
        }
    }

    #[test]
    fn register_node_preserves_existing_storage_stats_when_refresh_descriptor_omits_them() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        let node_id = NodeId::new_v4();

        let mut initial = mk_node(node_id, "dc-a", "rack-a", 500);
        initial.storage_stats = Some(sample_storage_stats(123));
        svc.register_node(initial);

        let replacement = mk_node(node_id, "dc-a", "rack-a", 400);
        svc.register_node(replacement);

        let node = svc
            .list_nodes()
            .into_iter()
            .find(|node| node.node_id == node_id)
            .expect("expected registered node");
        assert_eq!(
            node.storage_stats
                .as_ref()
                .map(|stats| stats.chunk_store_bytes),
            Some(123)
        );
        assert_eq!(node.free_bytes, 400);
    }

    #[test]
    fn touch_heartbeat_updates_storage_stats_summary() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        let node_id = NodeId::new_v4();

        svc.register_node(mk_node(node_id, "dc-a", "rack-a", 500));
        assert!(svc.touch_heartbeat(
            node_id,
            Some(450),
            Some(1_000),
            Some(sample_storage_stats(456)),
            None,
            Some("2.0.1".to_string()),
        ));

        let node = svc
            .list_nodes()
            .into_iter()
            .find(|node| node.node_id == node_id)
            .expect("expected registered node");
        assert_eq!(node.free_bytes, 450);
        assert_eq!(
            node.storage_stats
                .as_ref()
                .map(|stats| stats.chunk_store_bytes),
            Some(456)
        );
        assert_eq!(node.software_version.as_deref(), Some("2.0.1"));
    }

    #[test]
    fn placement_for_version_subject_uses_base_key() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();
        let node_d = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-a", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-b", "rack-7", 700));
        svc.register_node(mk_node(node_d, "dc-c", "rack-3", 600));

        let base = svc.placement_for_key("manual-check-12");
        let version = svc.placement_for_key("manual-check-12@ver-1234");

        assert_eq!(base.selected_nodes, version.selected_nodes);
    }

    #[test]
    fn replication_plan_aligns_base_and_version_desired_nodes() {
        let local = NodeId::new_v4();
        let policy = ReplicationPolicy {
            replication_factor: 3,
            ..ReplicationPolicy::default()
        };

        let mut svc = ClusterService::new(local, policy, 60);
        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();
        let node_d = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));
        svc.register_node(mk_node(node_d, "dc-d", "rack-4", 600));

        let keys = vec![
            "manual-check-12".to_string(),
            "manual-check-12@ver-1234".to_string(),
        ];
        let plan = svc.replication_plan(&keys);

        let base_item = plan
            .items
            .iter()
            .find(|item| item.key == "manual-check-12")
            .expect("base key item missing");
        let version_item = plan
            .items
            .iter()
            .find(|item| item.key == "manual-check-12@ver-1234")
            .expect("version key item missing");

        assert_eq!(base_item.desired_nodes, version_item.desired_nodes);
    }

    #[test]
    fn replication_plan_detects_missing_and_extra() {
        let local = NodeId::new_v4();
        let policy = ReplicationPolicy {
            replication_factor: 2,
            ..ReplicationPolicy::default()
        };

        let mut svc = ClusterService::new(local, policy, 60);
        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 100));

        svc.note_replica("k-sticky", node_a);
        svc.note_replica("k-sticky", node_c);
        svc.note_replica("k-missing", node_a);
        svc.note_replica("k-extra", node_a);
        svc.note_replica("k-extra", node_b);
        svc.note_replica("k-extra", node_c);

        let plan = svc.replication_plan(&[
            "k-sticky".to_string(),
            "k-missing".to_string(),
            "k-extra".to_string(),
        ]);

        assert!(
            plan.items.iter().all(|item| item.key != "k-sticky"),
            "at target replica count we keep existing nodes without swap churn"
        );

        let missing_item = plan
            .items
            .iter()
            .find(|item| item.key == "k-missing")
            .expect("missing-replica key should be planned");
        assert!(!missing_item.missing_nodes.is_empty());
        assert!(missing_item.extra_nodes.is_empty());

        let extra_item = plan
            .items
            .iter()
            .find(|item| item.key == "k-extra")
            .expect("over-replicated key should be planned");
        assert!(extra_item.missing_nodes.is_empty());
        assert_eq!(extra_item.extra_nodes.len(), 1);

        assert!(plan.under_replicated >= 1);
        assert!(plan.over_replicated >= 1);
    }

    #[test]
    fn replication_plan_snapshot_matches_direct_plan() {
        let local = NodeId::new_v4();
        let policy = ReplicationPolicy {
            replication_factor: 2,
            accepted_over_replication_items: 1,
            ..ReplicationPolicy::default()
        };

        let mut svc = ClusterService::new(local, policy, 60);
        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));

        svc.note_replica("k-missing", node_a);
        svc.note_replica("k-extra", node_a);
        svc.note_replica("k-extra", node_b);
        svc.note_replica("k-extra", node_c);
        svc.note_replica("k-deferred", node_a);
        svc.note_replica("k-deferred", node_b);
        svc.note_replica("k-deferred", node_c);

        let keys = vec![
            "k-missing".to_string(),
            "k-extra".to_string(),
            "k-deferred".to_string(),
        ];

        let mut direct_plan = svc.replication_plan(&keys);
        let (mut snapshot_plan, _) = svc.replication_plan_snapshot(&keys).into_plan_and_nodes();

        direct_plan.generated_at_unix = 0;
        snapshot_plan.generated_at_unix = 0;

        assert_eq!(snapshot_plan, direct_plan);
    }

    #[test]
    fn metadata_commit_quorum_uses_majority_rule() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));

        assert_eq!(svc.metadata_commit_quorum_size(), 2);
        assert!(svc.has_metadata_commit_quorum());

        if let Some(node) = svc.nodes.get_mut(&node_b) {
            node.status = NodeStatus::Offline;
        }

        assert!(svc.has_metadata_commit_quorum());

        if let Some(node) = svc.nodes.get_mut(&node_c) {
            node.status = NodeStatus::Offline;
        }

        assert!(!svc.has_metadata_commit_quorum());
    }

    #[test]
    fn metadata_commit_quorum_size_is_one_for_single_node() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        svc.register_node(mk_node(local, "dc-a", "rack-1", 500));

        assert_eq!(svc.metadata_commit_quorum_size(), 1);
        assert!(svc.has_metadata_commit_quorum());
    }

    #[test]
    fn remove_replica_keeps_live_availability_until_cleared() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        svc.register_node(mk_node(local, "dc-local", "rack-1", 1000));
        svc.register_node(mk_node(node_a, "dc-a", "rack-2", 900));
        svc.note_replica("subject-a", node_a);

        let before = svc.replication_plan(&["subject-a".to_string()]);
        assert_eq!(before.items.len(), 1);

        svc.remove_replica("subject-a", node_a);

        let after_replica_removal = svc.replication_plan(&["subject-a".to_string()]);
        let item = after_replica_removal
            .items
            .iter()
            .find(|item| item.key == "subject-a")
            .expect("expected live availability to keep subject visible");
        assert_eq!(item.current_nodes, vec![node_a]);

        svc.remove_available("subject-a", node_a);

        let after_availability_removal = svc.replication_plan(&["subject-a".to_string()]);
        assert!(after_availability_removal.items[0].current_nodes.is_empty());
        assert_eq!(after_availability_removal.items[0].missing_nodes.len(), 2);
    }

    #[test]
    fn import_export_replicas_roundtrip() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();

        let mut replicas = HashMap::new();
        replicas.insert("subject-a".to_string(), vec![node_b, node_a]);

        svc.import_replica_views(replicas, HashMap::new());
        let exported = svc.export_replicas_by_key();

        assert_eq!(exported.get("subject-a").map(Vec::len), Some(2));
        let nodes = exported.get("subject-a").unwrap();
        assert!(nodes.contains(&node_a));
        assert!(nodes.contains(&node_b));
    }

    #[test]
    fn import_replica_views_rebuilds_node_subject_indexes() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();

        let mut replicas = HashMap::new();
        replicas.insert("subject-a".to_string(), vec![node_b, node_a]);
        replicas.insert("subject-b".to_string(), vec![node_a]);

        let available = HashMap::from([
            ("subject-a".to_string(), vec![node_a]),
            ("subject-b".to_string(), vec![node_a]),
        ]);
        svc.import_replica_views(replicas, available);

        assert_eq!(
            svc.subjects_for_node(node_a),
            vec!["subject-a".to_string(), "subject-b".to_string()]
        );
        assert_eq!(
            svc.available_subjects_for_node(node_a),
            vec!["subject-a".to_string(), "subject-b".to_string()]
        );
        assert_eq!(svc.subjects_for_node(node_b), vec!["subject-a".to_string()]);
        assert!(svc.available_subjects_for_node(node_b).is_empty());
    }

    #[test]
    fn import_replica_views_leaves_empty_legacy_availability_unclaimed() {
        let local = NodeId::new_v4();
        let offline = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        svc.import_replica_views(
            HashMap::from([("subject-a".to_string(), vec![offline])]),
            HashMap::new(),
        );

        assert_eq!(
            svc.current_replica_nodes_for_subject("subject-a"),
            HashSet::new(),
            "legacy replica hints must not become current availability claims"
        );
        assert!(
            svc.available_subjects_for_node(offline).is_empty(),
            "peers converge current availability through their normal sync"
        );
    }

    #[test]
    fn import_replica_views_does_not_seed_versioned_availability_from_legacy_replicas() {
        let local = NodeId::new_v4();
        let offline = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        svc.import_replica_views(
            HashMap::from([
                ("subject-a".to_string(), vec![offline]),
                ("subject-a@ver-old".to_string(), vec![offline]),
                ("subject-a@ver-current".to_string(), vec![offline]),
            ]),
            HashMap::new(),
        );

        assert!(
            svc.current_replica_nodes_for_subject("subject-a")
                .is_empty()
        );
        assert!(
            svc.current_replica_nodes_for_subject("subject-a@ver-old")
                .is_empty()
        );
        assert!(
            svc.current_replica_nodes_for_subject("subject-a@ver-current")
                .is_empty()
        );
        assert_eq!(
            svc.export_available_by_key(),
            HashMap::new(),
            "persisting a legacy upgrade must not turn any replica hint into availability"
        );
    }

    #[test]
    fn import_nodes_restores_remote_nodes_as_offline() {
        let local = NodeId::new_v4();
        let remote = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        svc.import_nodes(vec![NodeDescriptor {
            node_id: remote,
            hostname: None,
            software_version: None,
            reachability: NodeReachability {
                public_api_url: Some("https://remote.example".to_string()),
                public_direct_urls: vec!["https://remote.example".to_string()],
                peer_api_url: Some("https://remote-internal.example".to_string()),
                peer_direct_urls: vec!["https://remote-internal.example".to_string()],
                peer_direct_candidates: vec![ConnectionCandidate {
                    kind: transport_sdk::CandidateKind::DirectHttps,
                    endpoint: "https://remote-internal.example".to_string(),
                    rtt_ms: None,
                    transport_hints: None,
                }],
                relay_required: false,
            },
            capabilities: NodeCapabilities {
                public_api: true,
                peer_api: true,
                relay_tunnel: true,
            },
            labels: HashMap::from([("dc".to_string(), "edge-a".to_string())]),
            capacity_bytes: 100,
            free_bytes: 40,
            storage_stats: None,
            last_heartbeat_unix: 123,
            status: NodeStatus::Online,
        }]);

        let node = svc
            .list_nodes()
            .into_iter()
            .find(|node| node.node_id == remote)
            .expect("remote node should be imported");
        assert_eq!(node.status, NodeStatus::Offline);
        assert_eq!(node.last_heartbeat_unix, 123);
        assert_eq!(node.public_api_url(), Some("https://remote.example"));
    }

    #[test]
    fn replace_node_available_view_replaces_previous_membership_without_touching_replicas() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();

        svc.note_replica("subject-a", node_a);
        svc.note_replica("subject-b", node_a);
        svc.note_replica("subject-b", node_b);

        let changed = svc.replace_node_available_view(node_a, &["subject-c".to_string()]);
        assert!(changed);

        let exported = svc.export_replicas_by_key();
        let subject_a = exported.get("subject-a").expect("subject-a replicas");
        assert_eq!(subject_a.len(), 1);
        assert!(subject_a.contains(&node_a));
        let subject_b = exported.get("subject-b").expect("subject-b replicas");
        assert_eq!(subject_b.len(), 2);
        assert!(subject_b.contains(&node_a));
        assert!(subject_b.contains(&node_b));
        assert_eq!(exported.get("subject-c"), None);

        assert_eq!(
            svc.available_subjects_for_node(node_a),
            vec!["subject-c".to_string()]
        );
    }

    #[test]
    fn replace_node_available_view_noop_when_identical() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        svc.note_replica("subject-a", node_a);

        let changed = svc.replace_node_available_view(node_a, &["subject-a".to_string()]);
        assert!(!changed);
    }

    #[test]
    fn reconcile_node_subjects_replaces_previous_membership_and_replicas() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();

        svc.note_replica("subject-a", node_a);
        svc.note_replica("subject-b", node_a);
        svc.note_replica("subject-b", node_b);

        let changed = svc.reconcile_node_subjects(node_a, &["subject-c".to_string()]);
        assert!(changed);

        let exported = svc.export_replicas_by_key();
        assert_eq!(exported.get("subject-a"), None);
        assert_eq!(exported.get("subject-b"), Some(&vec![node_b]));
        assert_eq!(exported.get("subject-c"), Some(&vec![node_a]));
        assert_eq!(
            svc.available_subjects_for_node(node_a),
            vec!["subject-c".to_string()]
        );
    }

    #[test]
    fn reconcile_node_subjects_noop_when_identical() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        svc.note_replica("subject-a", node_a);

        let changed = svc.reconcile_node_subjects(node_a, &["subject-a".to_string()]);
        assert!(!changed);
    }

    #[test]
    fn reconcile_node_subjects_preserves_historical_version_claims_for_live_base_key() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        svc.note_replica("subject-a", node_a);
        svc.note_replica("subject-a@ver-old", node_a);
        svc.note_replica("subject-a@ver-new", node_a);

        let changed = svc.reconcile_node_subjects(
            node_a,
            &["subject-a".to_string(), "subject-a@ver-new".to_string()],
        );
        assert!(changed);

        let exported = svc.export_replicas_by_key();
        assert_eq!(exported.get("subject-a"), Some(&vec![node_a]));
        assert_eq!(exported.get("subject-a@ver-new"), Some(&vec![node_a]));
        assert_eq!(exported.get("subject-a@ver-old"), Some(&vec![node_a]));
        assert_eq!(
            svc.available_subjects_for_node(node_a),
            vec!["subject-a".to_string(), "subject-a@ver-new".to_string()]
        );
        assert!(
            svc.current_replica_nodes_for_subject("subject-a@ver-old")
                .is_empty(),
            "historical source hints must not count as currently healthy replicas"
        );
    }

    #[test]
    fn import_replica_views_keeps_historical_claims_out_of_current_availability() {
        let local = NodeId::new_v4();
        let node_a = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        svc.import_replica_views(
            HashMap::from([
                ("subject-a".to_string(), vec![node_a]),
                ("subject-a@ver-old".to_string(), vec![node_a]),
                ("subject-a@ver-new".to_string(), vec![node_a]),
            ]),
            HashMap::from([
                ("subject-a".to_string(), vec![node_a]),
                ("subject-a@ver-new".to_string(), vec![node_a]),
            ]),
        );

        assert_eq!(
            svc.export_replicas_by_key().get("subject-a@ver-old"),
            Some(&vec![node_a]),
            "the historical source hint survives restart"
        );
        assert!(
            svc.current_replica_nodes_for_subject("subject-a@ver-old")
                .is_empty(),
            "the historical source hint must not become a current availability claim"
        );
        assert_eq!(
            svc.current_replica_nodes_for_subject("subject-a@ver-new"),
            HashSet::from([node_a])
        );
    }

    #[test]
    fn known_replication_subjects_include_available_only_subjects() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.replace_node_available_view(node_a, &["subject-a".to_string()]);

        assert_eq!(
            svc.known_replication_subjects(),
            vec!["subject-a".to_string()]
        );
    }

    #[test]
    fn replication_plan_uses_available_subject_view_when_replica_map_is_stale() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 2,
                ..ReplicationPolicy::default()
            },
            60,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.replace_node_available_view(node_a, &["subject-a".to_string()]);

        let plan = svc.replication_plan(&["subject-a".to_string()]);
        let item = plan
            .items
            .iter()
            .find(|item| item.key == "subject-a")
            .expect("expected replication plan item for available subject");

        assert_eq!(item.current_nodes, vec![node_a]);
        assert_eq!(item.missing_nodes.len(), 1);
        assert!(item.missing_nodes.contains(&node_b));
    }

    #[test]
    fn replication_plan_does_not_count_unadvertised_historical_claims() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 2,
                ..ReplicationPolicy::default()
            },
            60,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));

        svc.note_replica("subject-a", node_a);
        svc.note_replica("subject-a", node_b);
        svc.note_replica("subject-a@ver-old", node_a);
        svc.note_replica("subject-a@ver-old", node_b);
        svc.note_replica("subject-a@ver-new", node_b);

        svc.reconcile_node_subjects(
            node_a,
            &["subject-a".to_string(), "subject-a@ver-old".to_string()],
        );
        svc.reconcile_node_subjects(
            node_b,
            &["subject-a".to_string(), "subject-a@ver-new".to_string()],
        );

        let plan = svc.replication_plan(&["subject-a@ver-old".to_string()]);
        assert_eq!(plan.under_replicated, 1);
        assert_eq!(plan.items[0].current_nodes, vec![node_a]);
        assert_eq!(plan.items[0].missing_nodes, vec![node_b]);
        assert!(
            svc.replica_nodes_for_subject("subject-a@ver-old")
                .iter()
                .any(|n| n.node_id == node_b),
            "the stale claim is still useful for hash-level source discovery"
        );
    }

    #[test]
    fn replication_plan_keeps_current_offline_availability_until_the_claim_is_removed() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 2,
                ..ReplicationPolicy::default()
            },
            60,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();
        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));

        let key = (0..10_000)
            .map(|index| format!("offline-availability-{index}"))
            .find(|candidate| {
                let selected = svc.placement_for_key(candidate).selected_nodes;
                selected.contains(&node_a) && selected.contains(&node_b)
            })
            .expect("failed to find a key initially placed on node_a and node_b");
        svc.replace_node_available_view(node_a, std::slice::from_ref(&key));
        svc.replace_node_available_view(node_b, std::slice::from_ref(&key));
        svc.nodes.get_mut(&node_b).unwrap().status = NodeStatus::Offline;

        let while_unreachable = svc.replication_plan(std::slice::from_ref(&key));
        assert_eq!(while_unreachable.under_replicated, 0);
        assert!(
            while_unreachable.items.is_empty(),
            "a temporarily unreachable node with a current availability claim must not trigger a backfill: {:#?}",
            while_unreachable.items
        );

        svc.replace_node_available_view(node_b, &[]);
        let after_claim_removed = svc.replication_plan(std::slice::from_ref(&key));
        assert_eq!(after_claim_removed.under_replicated, 1);
        assert_eq!(after_claim_removed.items[0].missing_nodes, vec![node_c]);
    }

    #[test]
    fn update_health_keeps_local_node_online() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 0);
        svc.register_node(mk_node(local, "dc-a", "rack-1", 900));

        let transitioned = svc.update_health_and_detect_offline_transition();
        assert!(!transitioned);

        let local_node = svc
            .list_nodes()
            .into_iter()
            .find(|node| node.node_id == local)
            .expect("local node should exist");
        assert_eq!(local_node.status, NodeStatus::Online);
    }

    #[test]
    fn replication_plan_never_has_empty_desired_nodes_for_local_subject() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 3,
                ..ReplicationPolicy::default()
            },
            0,
        );

        let remote_a = NodeId::new_v4();
        let remote_b = NodeId::new_v4();
        svc.register_node(mk_node(local, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(remote_a, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(remote_b, "dc-c", "rack-3", 700));
        svc.note_replica("hello", local);

        svc.update_health_and_detect_offline_transition();
        let plan = svc.replication_plan(&["hello".to_string()]);

        if let Some(item) = plan.items.iter().find(|item| item.key == "hello") {
            assert!(
                !item.desired_nodes.is_empty(),
                "desired nodes must include at least the local online node"
            );
        }
    }

    #[test]
    fn replication_plan_limits_backfill_when_current_replica_not_in_desired_set() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 3,
                ..ReplicationPolicy::default()
            },
            0,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();
        let node_d = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));
        svc.register_node(mk_node(node_d, "dc-d", "rack-4", 600));

        let mut selected_key = None;
        for idx in 0..10_000 {
            let candidate = format!("hello-{idx}");
            let placement = svc.placement_for_key(&candidate);
            if placement.selected_nodes.len() == 3 && !placement.selected_nodes.contains(&node_a) {
                selected_key = Some(candidate);
                break;
            }
        }

        let key = selected_key.expect("failed to find key where desired set excludes node_a");
        svc.note_replica(&key, node_a);

        let plan = svc.replication_plan(std::slice::from_ref(&key));
        let item = plan
            .items
            .iter()
            .find(|item| item.key == key)
            .expect("expected replication plan item for key");

        assert_eq!(item.current_nodes, vec![node_a]);
        assert_eq!(item.missing_nodes.len(), 2);
        assert!(item.extra_nodes.is_empty());
    }

    #[test]
    fn replication_plan_ignores_offline_replicas_for_over_replication() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 2,
                ..ReplicationPolicy::default()
            },
            60,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();
        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));

        svc.note_replica("subject-a", node_a);
        svc.note_replica("subject-a", node_b);
        svc.note_replica("subject-a", node_c);

        let desired = svc.placement_for_key("subject-a").selected_nodes;
        let offline_node = [node_a, node_b, node_c]
            .into_iter()
            .find(|node_id| !desired.contains(node_id))
            .expect("expected one replica holder outside desired set");
        svc.nodes.get_mut(&offline_node).unwrap().status = NodeStatus::Offline;

        let plan = svc.replication_plan(&["subject-a".to_string()]);

        assert!(
            plan.items.iter().all(|item| item.key != "subject-a"),
            "offline remembered replica should not trigger over-replication: {:?}",
            plan.items
        );
        assert_eq!(plan.over_replicated, 0);
    }

    #[test]
    fn replication_plan_still_flags_online_extras_when_offline_replicas_exist() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 2,
                ..ReplicationPolicy::default()
            },
            60,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();
        let node_d = NodeId::new_v4();
        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));
        svc.register_node(mk_node(node_d, "dc-d", "rack-4", 600));

        let key = (0..10_000)
            .map(|idx| format!("subject-{idx}"))
            .find(|candidate| {
                let desired = svc.placement_for_key(candidate).selected_nodes;
                !desired.contains(&node_c) && !desired.contains(&node_d)
            })
            .expect("failed to find key where desired nodes exclude node_c and node_d");

        svc.note_replica(&key, node_a);
        svc.note_replica(&key, node_b);
        svc.note_replica(&key, node_c);
        svc.note_replica(&key, node_d);
        svc.nodes.get_mut(&node_d).unwrap().status = NodeStatus::Offline;

        let plan = svc.replication_plan(std::slice::from_ref(&key));
        let item = plan
            .items
            .iter()
            .find(|item| item.key == key)
            .expect("expected over-replicated item");

        assert!(item.missing_nodes.is_empty());
        assert_eq!(item.extra_nodes, vec![node_c]);
        assert_eq!(plan.over_replicated, 1);
    }

    #[test]
    fn remove_node_cleans_membership_and_replica_references() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));

        svc.note_replica("subject-a", node_a);
        svc.note_replica("subject-a", node_b);
        svc.note_replica("subject-b", node_a);

        assert!(svc.remove_node(node_a));
        assert!(!svc.nodes.contains_key(&node_a));

        let exported = svc.export_replicas_by_key();
        assert_eq!(exported.get("subject-a").map(Vec::len), Some(1));
        assert_eq!(exported.get("subject-b"), None);
        assert!(
            exported
                .get("subject-a")
                .map(|nodes| nodes.contains(&node_b))
                .unwrap_or(false)
        );
    }

    #[test]
    fn retirement_overrides_discovery_replica_import_and_offline_grace() {
        let local = NodeId::new_v4();
        let dead = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        let descriptor = mk_node(dead, "dc-a", "rack-a", 900);
        svc.register_node(mk_node(local, "dc-b", "rack-b", 800));
        svc.register_node(descriptor.clone());
        svc.note_replica("file@version", dead);
        let old_placement = svc.placement_snapshot();
        let old_plan = svc.replication_plan_snapshot(&["file@version".into()]);
        svc.retire_node(dead);
        assert!(svc.is_retired(dead));
        assert!(!svc.register_node(descriptor.clone()));
        svc.import_nodes(vec![descriptor]);
        assert!(!svc.note_replica("file@version", dead));
        assert!(!svc.reconcile_node_subjects(dead, &["file@version".into()]));
        let claims = HashMap::from([("file@version".into(), vec![dead])]);
        svc.import_replica_views(claims.clone(), claims);
        assert!(svc.node(dead).is_none());
        assert!(svc.export_replicas_by_key().is_empty());
        assert!(svc.export_available_by_key().is_empty());
        assert!(
            !svc.placement_snapshot()
                .placement_for_key_with_offline_grace("file", unix_ts(), u64::MAX)
                .selected_nodes
                .contains(&dead)
        );
        assert_eq!(svc.summary().total_nodes, 1);
        assert_eq!(svc.metadata_commit_quorum_size(), 1);
        assert!(
            !old_placement
                .placement_for_key_with_offline_grace("file", unix_ts(), u64::MAX)
                .selected_nodes
                .contains(&dead)
        );
        assert!(
            !old_plan.plan().items.iter().any(
                |item| item.current_nodes.contains(&dead) || item.desired_nodes.contains(&dead)
            )
        );
        assert!(
            old_plan
                .into_plan_and_nodes()
                .1
                .iter()
                .all(|node| node.node_id != dead)
        );
    }

    #[test]
    fn retirement_gates_restored_and_discovered_nodes_until_membership_catchup() {
        let local = NodeId::new_v4();
        let peer = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        svc.register_node(mk_node(local, "dc", "rack", 100));
        svc.retire_node(NodeId::new_v4());
        svc.register_node(mk_node(peer, "dc", "rack", 100));
        svc.note_replica("file", peer);
        assert!(svc.node(peer).is_none());
        assert!(
            svc.peer_candidates()
                .iter()
                .any(|node| node.node_id == peer)
        );
        assert_eq!(
            svc.metadata_commit_quorum_size(),
            2,
            "pending catch-up must not shrink quorum membership"
        );
        assert!(!svc.placement_for_key("file").selected_nodes.contains(&peer));
        assert!(
            !svc.replication_plan(&["file".into()])
                .items
                .iter()
                .any(|item| item.current_nodes.contains(&peer))
        );
        svc.mark_membership_synced(peer);
        assert!(svc.placement_for_key("file").selected_nodes.contains(&peer));
    }

    #[test]
    fn retirement_pending_membership_preserves_liveness_without_admitting_the_peer() {
        let local = NodeId::new_v4();
        let peer = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        svc.register_node(mk_node(local, "dc", "rack-a", 100));
        svc.register_node(mk_node(peer, "dc", "rack-b", 100));
        svc.require_membership_sync(peer);
        assert!(svc.node(peer).is_none());
        assert_eq!(
            svc.peer_candidates()
                .into_iter()
                .find(|node| node.node_id == peer)
                .unwrap()
                .status,
            NodeStatus::Online
        );
        svc.pending_nodes
            .get_mut(&peer)
            .unwrap()
            .last_heartbeat_unix = 0;
        assert!(svc.update_health_and_detect_offline_transition());
        assert_eq!(svc.pending_nodes[&peer].status, NodeStatus::Offline);
        assert!(svc.touch_heartbeat(peer, None, None, None, None, None));
        assert_eq!(svc.pending_nodes[&peer].status, NodeStatus::Online);
        assert!(
            svc.node(peer).is_none(),
            "a heartbeat must not bypass membership admission"
        );
        assert!(!svc.placement_for_key("file").selected_nodes.contains(&peer));
        assert!(!svc.has_metadata_commit_quorum());
    }

    #[test]
    fn retirement_pending_local_storage_updates_preserve_admission_fence() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        svc.register_node(mk_node(local, "dc", "rack", 100));
        svc.require_membership_sync(local);
        let stats = NodeStorageStatsSummary {
            collected_at_unix: 1,
            latest_snapshot_id: None,
            latest_snapshot_created_at_unix: None,
            latest_snapshot_object_count: 0,
            chunk_store_bytes: 7,
            manifest_store_bytes: 0,
            metadata_db_bytes: 0,
            media_cache_bytes: 0,
            latest_snapshot_logical_bytes: 0,
            latest_snapshot_unique_chunk_bytes: 0,
        };
        assert!(svc.update_node_storage(local, 200, 300, Some(stats.clone())));
        assert_eq!(svc.pending_nodes[&local].free_bytes, 200);
        assert_eq!(svc.pending_nodes[&local].capacity_bytes, 300);
        assert_eq!(svc.pending_nodes[&local].storage_stats, Some(stats.clone()));
        let updated_stats = NodeStorageStatsSummary {
            chunk_store_bytes: 8,
            ..stats
        };
        assert!(svc.update_node_storage_stats(local, updated_stats.clone()));
        assert_eq!(svc.pending_nodes[&local].storage_stats, Some(updated_stats));
        assert!(!svc.membership_ready());
        assert!(svc.placement_for_key("file").selected_nodes.is_empty());
    }

    #[test]
    fn retirement_restored_local_identity_waits_for_membership_catchup() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        let descriptor = mk_node(local, "dc", "rack", 100);
        svc.register_node(descriptor.clone());
        svc.require_membership_sync(local);
        svc.register_node(descriptor);
        assert!(!svc.summary().membership_ready);
        assert!(svc.placement_for_key("file").selected_nodes.is_empty());
        svc.mark_membership_synced(local);
        assert!(svc.summary().membership_ready);
        assert_eq!(svc.placement_for_key("file").selected_nodes, vec![local]);
    }

    #[test]
    fn retirement_removes_orphan_claims_without_a_descriptor() {
        let local = NodeId::new_v4();
        let dead = NodeId::new_v4();
        let mut svc = ClusterService::new(local, ReplicationPolicy::default(), 60);
        svc.note_replica("orphan", dead);
        svc.retire_node(dead);
        assert!(svc.export_replicas_by_key().is_empty());
        assert!(svc.export_available_by_key().is_empty());
    }

    #[test]
    fn replication_plan_handles_divergent_versions_for_same_key() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 3,
                ..ReplicationPolicy::default()
            },
            60,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));

        svc.note_replica("hello", node_a);
        svc.note_replica("hello@ver-a", node_a);
        svc.note_replica("hello@ver-b", node_b);

        let keys = vec![
            "hello".to_string(),
            "hello@ver-a".to_string(),
            "hello@ver-b".to_string(),
        ];

        let plan = svc.replication_plan(&keys);

        assert!(
            !plan.items.is_empty(),
            "replication plan should remain visible for divergent version subjects"
        );
        assert!(
            plan.under_replicated >= 1,
            "divergent version subjects should still be considered for missing replicas"
        );

        let version_items = plan
            .items
            .iter()
            .filter(|item| item.key.starts_with("hello@"))
            .collect::<Vec<_>>();
        assert!(
            !version_items.is_empty(),
            "expected replication items for per-version subjects"
        );

        for item in version_items {
            assert!(
                !item.missing_nodes.is_empty(),
                "version subject {} should have missing nodes when only one current holder exists",
                item.key
            );
        }
    }

    #[test]
    fn replication_plan_same_key_multi_writer_keeps_visibility_without_forced_eviction() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 3,
                ..ReplicationPolicy::default()
            },
            60,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();
        let node_d = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));
        svc.register_node(mk_node(node_d, "dc-d", "rack-4", 600));

        svc.note_replica("hello", node_a);
        svc.note_replica("hello", node_b);
        svc.note_replica("hello@ver-a", node_a);
        svc.note_replica("hello@ver-b", node_b);

        let keys = vec![
            "hello".to_string(),
            "hello@ver-a".to_string(),
            "hello@ver-b".to_string(),
        ];
        let plan = svc.replication_plan(&keys);

        let hello_item = plan
            .items
            .iter()
            .find(|item| item.key == "hello")
            .expect("expected base key replication item to remain visible");

        assert_eq!(hello_item.current_nodes.len(), 2);
        assert_eq!(hello_item.missing_nodes.len(), 1);
        assert!(
            hello_item.extra_nodes.is_empty(),
            "base key should not force-evict writer nodes while still under target"
        );

        let version_a = plan
            .items
            .iter()
            .find(|item| item.key == "hello@ver-a")
            .expect("expected version-a replication item");
        assert_eq!(version_a.current_nodes, vec![node_a]);
        assert_eq!(version_a.missing_nodes.len(), 2);
        assert!(version_a.extra_nodes.is_empty());

        let version_b = plan
            .items
            .iter()
            .find(|item| item.key == "hello@ver-b")
            .expect("expected version-b replication item");
        assert_eq!(version_b.current_nodes, vec![node_b]);
        assert_eq!(version_b.missing_nodes.len(), 2);
        assert!(version_b.extra_nodes.is_empty());
    }

    #[test]
    fn replication_plan_defers_over_replication_within_tolerance_budget() {
        let local = NodeId::new_v4();
        let mut svc = ClusterService::new(
            local,
            ReplicationPolicy {
                replication_factor: 2,
                accepted_over_replication_items: 2,
                ..ReplicationPolicy::default()
            },
            60,
        );

        let node_a = NodeId::new_v4();
        let node_b = NodeId::new_v4();
        let node_c = NodeId::new_v4();

        svc.register_node(mk_node(node_a, "dc-a", "rack-1", 900));
        svc.register_node(mk_node(node_b, "dc-b", "rack-2", 800));
        svc.register_node(mk_node(node_c, "dc-c", "rack-3", 700));

        svc.note_replica("k1", node_a);
        svc.note_replica("k1", node_b);
        svc.note_replica("k1", node_c);
        svc.note_replica("k2", node_a);
        svc.note_replica("k2", node_b);
        svc.note_replica("k2", node_c);

        let plan = svc.replication_plan(&["k1".to_string(), "k2".to_string()]);

        assert_eq!(plan.over_replicated, 0);
        assert_eq!(plan.cleanup_deferred_items, 2);
        assert_eq!(plan.cleanup_deferred_extra_nodes, 2);

        for item in &plan.items {
            assert!(item.missing_nodes.is_empty());
            assert!(item.extra_nodes.is_empty());
            assert_eq!(
                item.cleanup_option,
                ReplicationCleanupOption::DeferredWithinTolerance
            );
            assert_eq!(item.deferred_extra_nodes, 1);
        }
    }
}
