//! Pure platform-agnostic UI state model and reducers for `oxdrive` frontends.
//!
//! Zero GPUI/OS dependencies: reusable across Linux/macOS GPUI, future mobile/web apps, and
//! deterministic headless unit tests.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use chrono::{DateTime, Utc};
use oxdrive_ipc::{
    ConflictInfo, DaemonStatus, DurableEvent, DurableEventKind, EntryKind, EphemeralEvent,
    FolderEntry, PinRuleInfo, PolicyState, ServerFrame, StorageStats, SyncState, TransferDirection,
};

use crate::format::format_relative_time;

/// Below this window width, Concept B (2-pane OX Workbench) collapses cleanly into
/// Concept A (compact single-column Quick Deck).
pub const COMPACT_WIDTH_PX: f32 = 640.0;

const MAX_ACTIVITY_ROWS: usize = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NavTab {
    #[default]
    Home,
    Offline,
    Conflicts,
    Settings,
}

impl NavTab {
    pub fn label(self) -> &'static str {
        match self {
            NavTab::Home => "Home",
            NavTab::Offline => "Offline Folders",
            NavTab::Conflicts => "Conflicts",
            NavTab::Settings => "Settings",
        }
    }

    pub fn short_label(self) -> &'static str {
        match self {
            NavTab::Home => "Activity",
            NavTab::Offline => "Offline",
            NavTab::Conflicts => "Conflicts",
            NavTab::Settings => "Settings",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FolderFilter {
    #[default]
    All,
    Pinned,
    MyDrive,
    SharedDrives,
    SharedWithMe,
}

impl FolderFilter {
    pub const ALL: [FolderFilter; 5] = [
        FolderFilter::All,
        FolderFilter::Pinned,
        FolderFilter::MyDrive,
        FolderFilter::SharedDrives,
        FolderFilter::SharedWithMe,
    ];

    pub fn label(self) -> &'static str {
        match self {
            FolderFilter::All => "All",
            FolderFilter::Pinned => "Pinned offline",
            FolderFilter::MyDrive => "My Drive",
            FolderFilter::SharedDrives => "Shared drives",
            FolderFilter::SharedWithMe => "Shared with me",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
    Connecting,
    Connected,
    Disconnected { reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncBadge {
    Synced,
    Syncing,
    Paused,
    Attention,
    Offline,
    Error,
}

impl SyncBadge {
    pub fn label(self) -> &'static str {
        match self {
            SyncBadge::Synced => "SYNCED",
            SyncBadge::Syncing => "SYNCING",
            SyncBadge::Paused => "PAUSED",
            SyncBadge::Attention => "CONFLICT",
            SyncBadge::Offline => "OFFLINE",
            SyncBadge::Error => "ERROR",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeTone {
    Info,
    Success,
    Warning,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UiNotice {
    pub tone: NoticeTone,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveTransfer {
    pub item_id: i64,
    pub label: String,
    pub direction: TransferDirection,
    pub bytes: u64,
    pub total: Option<u64>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityRow {
    pub seq: i64,
    pub timestamp: DateTime<Utc>,
    pub summary: String,
    pub detail: String,
    pub path: Option<String>,
    pub is_conflict: bool,
    pub is_policy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VisibleTreeRow {
    pub entry: FolderEntry,
    pub depth: usize,
    pub expanded: bool,
    pub loading: bool,
}

#[derive(Debug, Clone)]
pub struct UiModel {
    pub connection: ConnectionState,
    pub status: Option<DaemonStatus>,
    pub storage: Option<StorageStats>,
    pub pins: Vec<PinRuleInfo>,
    pub conflicts: Vec<ConflictInfo>,
    pub children_by_path: BTreeMap<String, Vec<FolderEntry>>,
    pub expanded_paths: BTreeSet<String>,
    pub loading_paths: BTreeSet<String>,
    pub transfers: BTreeMap<i64, ActiveTransfer>,
    pub activity: VecDeque<ActivityRow>,
    pub active_tab: NavTab,
    pub folder_filter: FolderFilter,
    pub search_query: String,
    pub notice: Option<UiNotice>,
    pub last_synced_at: Option<DateTime<Utc>>,
    pub latest_seq: i64,
}

impl Default for UiModel {
    fn default() -> Self {
        let mut expanded = BTreeSet::new();
        expanded.insert("/".to_string());
        Self {
            connection: ConnectionState::Connecting,
            status: None,
            storage: None,
            pins: Vec::new(),
            conflicts: Vec::new(),
            children_by_path: BTreeMap::new(),
            expanded_paths: expanded,
            loading_paths: BTreeSet::new(),
            transfers: BTreeMap::new(),
            activity: VecDeque::new(),
            active_tab: NavTab::Home,
            folder_filter: FolderFilter::All,
            search_query: String::new(),
            notice: None,
            last_synced_at: None,
            latest_seq: 0,
        }
    }
}

impl UiModel {
    pub fn apply_status(&mut self, status: DaemonStatus, now: DateTime<Utc>) {
        self.latest_seq = self.latest_seq.max(status.latest_event_seq);
        if status.sync_state == SyncState::Idle {
            self.last_synced_at = Some(now);
        }
        self.connection = ConnectionState::Connected;
        self.status = Some(status);
    }

    pub fn apply_storage(&mut self, storage: StorageStats) {
        self.storage = Some(storage);
    }

    pub fn apply_pins(&mut self, pins: Vec<PinRuleInfo>) {
        self.pins = pins;
    }

    pub fn apply_conflicts(&mut self, conflicts: Vec<ConflictInfo>) {
        self.conflicts = conflicts;
    }

    pub fn apply_children(&mut self, parent_path: &str, entries: Vec<FolderEntry>) {
        let norm = normalize_path(parent_path);
        self.loading_paths.remove(&norm);
        self.children_by_path.insert(norm, entries);
    }

    pub fn apply_recent_activity(&mut self, events: Vec<DurableEvent>) {
        self.activity.clear();
        for ev in events {
            self.latest_seq = self.latest_seq.max(ev.seq);
            self.activity.push_back(durable_to_activity(&ev));
        }
        while self.activity.len() > MAX_ACTIVITY_ROWS {
            self.activity.pop_back();
        }
    }

    pub fn apply_disconnected(&mut self, reason: impl Into<String>) {
        self.connection = ConnectionState::Disconnected {
            reason: reason.into(),
        };
        self.transfers.clear();
    }

    pub fn set_notice(&mut self, tone: NoticeTone, message: impl Into<String>) {
        self.notice = Some(UiNotice {
            tone,
            message: message.into(),
        });
    }

    pub fn clear_notice(&mut self) {
        self.notice = None;
    }

    /// Processes a live IPC event frame. Returns `true` if the UI should refresh cached snapshot
    /// lists (pins/conflicts/children/storage) in the background.
    pub fn apply_server_frame(&mut self, frame: ServerFrame, now: DateTime<Utc>) -> bool {
        match frame {
            ServerFrame::DurableEvent(ev) => {
                self.latest_seq = self.latest_seq.max(ev.seq);
                if let DurableEventKind::SyncStateChanged { state } = &ev.kind {
                    if let Some(st) = &mut self.status {
                        st.sync_state = *state;
                    }
                    if *state == SyncState::Idle {
                        self.last_synced_at = Some(now);
                    }
                }
                let row = durable_to_activity(&ev);
                if self.activity.front().map(|r| r.seq) != Some(row.seq) {
                    self.activity.push_front(row);
                    while self.activity.len() > MAX_ACTIVITY_ROWS {
                        self.activity.pop_back();
                    }
                }
                true
            }
            ServerFrame::EphemeralEvent(EphemeralEvent::TransferProgress {
                item_id,
                name,
                direction,
                bytes,
                total,
            }) => {
                let completed = total.is_some_and(|t| t > 0 && bytes >= t);
                if completed {
                    self.transfers.remove(&item_id);
                    true
                } else {
                    let label = name
                        .or_else(|| self.find_entry_name(item_id))
                        .unwrap_or_else(|| format!("File #{item_id}"));
                    self.transfers.insert(
                        item_id,
                        ActiveTransfer {
                            item_id,
                            label,
                            direction,
                            bytes,
                            total,
                            updated_at: now,
                        },
                    );
                    false
                }
            }
            ServerFrame::Welcome { .. } | ServerFrame::Response(_) => false,
        }
    }

    /// Toggles folder expansion; returns `true` if the caller should issue `ListChildren`.
    pub fn toggle_expand(&mut self, path: &str) -> bool {
        let norm = normalize_path(path);
        if self.expanded_paths.contains(&norm) {
            self.expanded_paths.remove(&norm);
            false
        } else {
            self.expanded_paths.insert(norm.clone());
            let needs_fetch = !self.children_by_path.contains_key(&norm);
            if needs_fetch {
                self.loading_paths.insert(norm);
            }
            needs_fetch
        }
    }

    pub fn unresolved_conflicts(&self) -> Vec<&ConflictInfo> {
        self.conflicts.iter().filter(|c| !c.resolved).collect()
    }

    pub fn unresolved_conflict_count(&self) -> usize {
        self.conflicts.iter().filter(|c| !c.resolved).count()
    }

    pub fn is_paused(&self) -> bool {
        self.storage.as_ref().is_some_and(|s| s.paused)
            || self
                .status
                .as_ref()
                .is_some_and(|s| s.sync_state == SyncState::Paused)
    }

    pub fn active_transfer_list(&self) -> Vec<&ActiveTransfer> {
        self.transfers.values().collect()
    }

    pub fn cache_usage_ratio(&self) -> f32 {
        let Some(st) = &self.storage else {
            return 0.0;
        };
        if st.cache_limit_bytes == 0 {
            return 0.0;
        }
        (st.cache_bytes as f32 / st.cache_limit_bytes as f32).clamp(0.0, 1.0)
    }

    pub fn sync_headline(&self, now: DateTime<Utc>) -> (SyncBadge, String) {
        match &self.connection {
            ConnectionState::Connecting => {
                return (SyncBadge::Syncing, "Connecting to oxdrive daemon…".into());
            }
            ConnectionState::Disconnected { .. } => {
                return (
                    SyncBadge::Offline,
                    "Daemon not running — start oxdrive-daemon".into(),
                );
            }
            ConnectionState::Connected => {}
        }

        let conflicts = self.unresolved_conflict_count();
        let Some(st) = &self.status else {
            return (SyncBadge::Syncing, "Loading status…".into());
        };

        if st.sync_state == SyncState::Paused {
            return (SyncBadge::Paused, "Sync paused".into());
        }
        if st.sync_state == SyncState::Error {
            return (SyncBadge::Error, "Sync error — retry when ready".into());
        }
        if st.sync_state == SyncState::Offline {
            return (
                SyncBadge::Offline,
                "Offline — pinned folders remain available".into(),
            );
        }
        if conflicts > 0 {
            let noun = if conflicts == 1 {
                "conflict"
            } else {
                "conflicts"
            };
            return (
                SyncBadge::Attention,
                format!("{conflicts} {noun} waiting for review"),
            );
        }
        if st.sync_state == SyncState::Syncing
            || st.pending_uploads > 0
            || st.active_downloads > 0
            || !self.transfers.is_empty()
        {
            let active = self.transfers.len() as u64 + st.pending_uploads + st.active_downloads;
            return (
                SyncBadge::Syncing,
                if active > 0 {
                    format!("Syncing {active} active items…")
                } else {
                    "Syncing with Google Drive…".into()
                },
            );
        }
        let ago = self
            .last_synced_at
            .map(|ts| format!(" · {}", format_relative_time(ts, now)))
            .unwrap_or_default();
        (SyncBadge::Synced, format!("Everything up to date{ago}"))
    }

    /// Flattens the loaded folder tree applying `folder_filter` and `search_query`.
    pub fn visible_tree_rows(&self) -> Vec<VisibleTreeRow> {
        let query = self.search_query.trim().to_lowercase();
        let mut out = Vec::new();
        self.collect_tree_rows("/", 0, &query, &mut out);
        out
    }

    fn collect_tree_rows(
        &self,
        parent_path: &str,
        depth: usize,
        query: &str,
        out: &mut Vec<VisibleTreeRow>,
    ) {
        let norm = normalize_path(parent_path);
        let Some(entries) = self.children_by_path.get(&norm) else {
            return;
        };
        for entry in entries {
            if !matches_scope_filter(entry, self.folder_filter) {
                continue;
            }
            let is_dir = matches!(entry.kind, EntryKind::Folder);
            let expanded = is_dir && self.expanded_paths.contains(&entry.path);
            let loading = is_dir && self.loading_paths.contains(&entry.path);

            let matches_query = query.is_empty()
                || entry.name.to_lowercase().contains(query)
                || entry.path.to_lowercase().contains(query);
            let matches_pin =
                self.folder_filter != FolderFilter::Pinned || entry.policy == PolicyState::Pinned;

            if matches_query && matches_pin {
                out.push(VisibleTreeRow {
                    entry: entry.clone(),
                    depth,
                    expanded,
                    loading,
                });
            }
            if expanded {
                self.collect_tree_rows(&entry.path, depth + 1, query, out);
            }
        }
    }

    fn find_entry_name(&self, item_id: i64) -> Option<String> {
        for entries in self.children_by_path.values() {
            if let Some(found) = entries.iter().find(|e| e.local_id == item_id) {
                return Some(found.name.clone());
            }
        }
        if let Some(pin) = self.pins.iter().find(|p| p.local_id == item_id) {
            return Some(pin.path.clone());
        }
        None
    }
}

fn matches_scope_filter(entry: &FolderEntry, filter: FolderFilter) -> bool {
    let p = entry.path.as_str();
    match filter {
        FolderFilter::All | FolderFilter::Pinned => true,
        FolderFilter::MyDrive => {
            !p.starts_with("/Shared drives") && !p.starts_with("/Shared with me")
        }
        FolderFilter::SharedDrives => p == "/Shared drives" || p.starts_with("/Shared drives/"),
        FolderFilter::SharedWithMe => p == "/Shared with me" || p.starts_with("/Shared with me/"),
    }
}

fn normalize_path(path: &str) -> String {
    if path.is_empty() || path == "/" {
        "/".to_string()
    } else {
        let trimmed = path.trim_end_matches('/');
        if trimmed.starts_with('/') {
            trimmed.to_string()
        } else {
            format!("/{trimmed}")
        }
    }
}

fn durable_to_activity(ev: &DurableEvent) -> ActivityRow {
    match &ev.kind {
        DurableEventKind::SyncStateChanged { state } => ActivityRow {
            seq: ev.seq,
            timestamp: ev.timestamp,
            summary: format!("Sync state: {state:?}"),
            detail: "daemon".into(),
            path: None,
            is_conflict: false,
            is_policy: false,
        },
        DurableEventKind::ConflictDetected { path, reason, .. } => ActivityRow {
            seq: ev.seq,
            timestamp: ev.timestamp,
            summary: format!("Conflict in {path}"),
            detail: reason.clone(),
            path: Some(path.clone()),
            is_conflict: true,
            is_policy: false,
        },
        DurableEventKind::PolicyChanged {
            path,
            policy,
            item_id,
        } => {
            let label = path.clone().unwrap_or_else(|| format!("Item #{item_id}"));
            let verb = match policy {
                PolicyState::Pinned => "Pinned offline",
                PolicyState::OnlineOnly => "Set online-only",
                PolicyState::Excluded => "Excluded",
            };
            ActivityRow {
                seq: ev.seq,
                timestamp: ev.timestamp,
                summary: label,
                detail: verb.into(),
                path: path.clone(),
                is_conflict: false,
                is_policy: true,
            }
        }
        DurableEventKind::ReplicaUpdated {
            item_id,
            name,
            path,
            change_kind,
        } => {
            let summary = name
                .clone()
                .or_else(|| {
                    path.as_deref()
                        .and_then(|p| p.rsplit('/').next())
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                })
                .unwrap_or_else(|| format!("File #{item_id}"));
            let detail = match change_kind.as_str() {
                "remote_upsert" => "synced from Drive".into(),
                "remote_trashed" | "remote_removed" => "removed on Drive".into(),
                "generation_queued" => "queued for upload".into(),
                "bootstrap_complete" => "initial sync finished".into(),
                other => other.replace('_', " "),
            };
            ActivityRow {
                seq: ev.seq,
                timestamp: ev.timestamp,
                summary,
                detail,
                path: path.clone(),
                is_conflict: false,
                is_policy: false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxdrive_ipc::IPC_PROTOCOL_VERSION;

    fn sample_entry(
        id: i64,
        name: &str,
        path: &str,
        kind: EntryKind,
        policy: PolicyState,
    ) -> FolderEntry {
        FolderEntry {
            local_id: id,
            name: name.into(),
            path: path.into(),
            kind,
            size: 4096,
            hydrated: policy == PolicyState::Pinned,
            policy,
            direct_pinned: policy == PolicyState::Pinned,
            has_conflict: false,
            modified_time: None,
            can_edit: true,
        }
    }

    #[test]
    fn tree_expansion_search_and_scope_filters_work() {
        let mut model = UiModel::default();
        model.apply_children(
            "/",
            vec![
                sample_entry(2, "Work", "/Work", EntryKind::Folder, PolicyState::Pinned),
                sample_entry(
                    3,
                    "Shared drives",
                    "/Shared drives",
                    EntryKind::Folder,
                    PolicyState::OnlineOnly,
                ),
            ],
        );
        assert!(model.toggle_expand("/Work"));
        model.apply_children(
            "/Work",
            vec![sample_entry(
                4,
                "Spec.md",
                "/Work/Spec.md",
                EntryKind::File,
                PolicyState::Pinned,
            )],
        );

        let all = model.visible_tree_rows();
        assert_eq!(all.len(), 3);
        assert_eq!(all[1].entry.name, "Spec.md");
        assert_eq!(all[1].depth, 1);

        model.folder_filter = FolderFilter::Pinned;
        let pinned = model.visible_tree_rows();
        assert_eq!(pinned.len(), 2);
        assert!(pinned.iter().all(|r| r.entry.policy == PolicyState::Pinned));

        model.folder_filter = FolderFilter::All;
        model.search_query = "spec".into();
        let searched = model.visible_tree_rows();
        assert_eq!(searched.len(), 1);
        assert_eq!(searched[0].entry.path, "/Work/Spec.md");
    }

    #[test]
    fn live_transfers_and_conflict_badge_update_headline() {
        let now = Utc::now();
        let mut model = UiModel::default();
        model.apply_status(
            DaemonStatus {
                protocol_version: IPC_PROTOCOL_VERSION,
                account_email: Some("oscar@example.com".into()),
                mount_path: "/home/oscar/GoogleDrive".into(),
                mounted: true,
                sync_state: SyncState::Idle,
                pending_uploads: 0,
                active_downloads: 0,
                conflicts: 0,
                latest_event_seq: 1,
            },
            now,
        );
        assert_eq!(model.sync_headline(now).0, SyncBadge::Synced);

        // Ephemeral progress puts UI into Syncing until completed.
        let refresh = model.apply_server_frame(
            ServerFrame::EphemeralEvent(EphemeralEvent::TransferProgress {
                item_id: 99,
                name: Some("proposal.pdf".into()),
                direction: TransferDirection::Download,
                bytes: 512,
                total: Some(1024),
            }),
            now,
        );
        assert!(!refresh);
        assert_eq!(model.sync_headline(now).0, SyncBadge::Syncing);
        assert_eq!(model.active_transfer_list().len(), 1);
        assert_eq!(model.active_transfer_list()[0].label, "proposal.pdf");

        // Completion removes transfer and requests snapshot refresh.
        let refresh = model.apply_server_frame(
            ServerFrame::EphemeralEvent(EphemeralEvent::TransferProgress {
                item_id: 99,
                name: Some("proposal.pdf".into()),
                direction: TransferDirection::Download,
                bytes: 1024,
                total: Some(1024),
            }),
            now,
        );
        assert!(refresh);
        assert!(model.active_transfer_list().is_empty());

        // Unresolved conflict elevates badge to Attention.
        model.apply_conflicts(vec![ConflictInfo {
            conflict_id: "c1".into(),
            local_id: 4,
            path: "/Work/Notes.md".into(),
            conflict_copy_remote_id: Some("remote-copy".into()),
            reason: "remote head changed".into(),
            resolved: false,
            created_at: now,
            local_size: Some(14_200),
        }]);
        assert_eq!(model.sync_headline(now).0, SyncBadge::Attention);
    }
}
