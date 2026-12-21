use serde::{Deserialize, Serialize};

/// Snapshot of an item on one side (local or remote) or at the last agreed base state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionSnapshot {
    pub name: String,
    pub parent_id: String,
    pub content_hash: String,
    pub exists: bool,
}

impl VersionSnapshot {
    pub fn absent() -> Self {
        Self {
            name: String::new(),
            parent_id: String::new(),
            content_hash: String::new(),
            exists: false,
        }
    }

    pub fn file(name: impl Into<String>, parent_id: impl Into<String>, hash: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            parent_id: parent_id.into(),
            content_hash: hash.into(),
            exists: true,
        }
    }
}

/// Resolution choice supplied by the user for an unresolved conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictResolution {
    KeepLocal,
    KeepRemote,
    KeepBoth,
}

impl ConflictResolution {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "keep_local" => Some(Self::KeepLocal),
            "keep_remote" => Some(Self::KeepRemote),
            "keep_both" => Some(Self::KeepBoth),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::KeepLocal => "keep_local",
            Self::KeepRemote => "keep_remote",
            Self::KeepBoth => "keep_both",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictKind {
    EditEdit,
    EditDelete,
    NameCollision,
}

impl ConflictKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::EditEdit => "edit_edit",
            Self::EditDelete => "edit_delete",
            Self::NameCollision => "name_collision",
        }
    }
}

/// Action produced by the deterministic 3-way Local vs. Base vs. Remote reconciler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileAction {
    /// Both sides already agree with each other (update base if needed).
    NoOp,
    /// Upload local create/edit to remote.
    PushUp,
    /// Download remote create/edit to local.
    PullDown,
    /// Move/rename remote item to match local.
    MoveRemote,
    /// Move/rename local item to match remote.
    MoveLocal,
    /// Trash remote item (local deleted, remote unchanged).
    DeleteRemote,
    /// Remove/trash local item (remote deleted, local unchanged).
    DeleteLocal,
    /// Concurrent incompatible mutations requiring user action (never silently drop data).
    Conflict(ConflictKind),
}

/// Pure three-way reconciliation function.
/// Guarantees zero silent data loss: whenever both sides diverge from `base` with
/// different states, emits `ReconcileAction::Conflict(_)`.
pub fn reconcile_three_way(
    base: &VersionSnapshot,
    local: &VersionSnapshot,
    remote: &VersionSnapshot,
) -> ReconcileAction {
    if local == remote {
        return ReconcileAction::NoOp;
    }

    let local_changed = local != base;
    let remote_changed = remote != base;

    match (local_changed, remote_changed) {
        (false, false) => ReconcileAction::NoOp,
        // Only local changed since base
        (true, false) => {
            if !local.exists {
                ReconcileAction::DeleteRemote
            } else if !base.exists {
                ReconcileAction::PushUp
            } else if local.content_hash != base.content_hash {
                ReconcileAction::PushUp
            } else {
                ReconcileAction::MoveRemote
            }
        }
        // Only remote changed since base
        (false, true) => {
            if !remote.exists {
                ReconcileAction::DeleteLocal
            } else if !base.exists {
                ReconcileAction::PullDown
            } else if remote.content_hash != base.content_hash {
                ReconcileAction::PullDown
            } else {
                ReconcileAction::MoveLocal
            }
        }
        // Both sides changed since base
        (true, true) => match (local.exists, remote.exists) {
            (false, false) => ReconcileAction::NoOp,
            (true, false) | (false, true) => ReconcileAction::Conflict(ConflictKind::EditDelete),
            (true, true) => {
                if !base.exists {
                    // Created independently on both sides with different content/location.
                    ReconcileAction::Conflict(ConflictKind::NameCollision)
                } else {
                    ReconcileAction::Conflict(ConflictKind::EditEdit)
                }
            }
        },
    }
}

/// Formats a non-colliding sibling name for `keep_both` conflict resolution.
pub fn conflict_copy_name(file_name: &str, suffix: &str) -> String {
    if let Some(dot) = file_name.rfind('.') {
        if dot > 0 {
            let (stem, ext) = file_name.split_at(dot);
            return format!("{stem} ({suffix}){ext}");
        }
    }
    format!("{file_name} ({suffix})")
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn arb_snapshot() -> impl Strategy<Value = VersionSnapshot> {
        prop_oneof![
            Just(VersionSnapshot::absent()),
            ("[a-z]{1,4}", "[a-z]{1,2}", "[0-9a-f]{4}")
                .prop_map(|(name, parent, hash)| VersionSnapshot::file(name, parent, hash)),
        ]
    }

    #[test]
    fn basic_three_way_cases() {
        let base = VersionSnapshot::file("a.txt", "root", "h1");
        let l_edit = VersionSnapshot::file("a.txt", "root", "h2");
        let r_edit = VersionSnapshot::file("a.txt", "root", "h3");
        let l_move = VersionSnapshot::file("b.txt", "root", "h1");
        let absent = VersionSnapshot::absent();

        assert_eq!(reconcile_three_way(&base, &base, &base), ReconcileAction::NoOp);
        assert_eq!(reconcile_three_way(&base, &l_edit, &base), ReconcileAction::PushUp);
        assert_eq!(reconcile_three_way(&base, &base, &r_edit), ReconcileAction::PullDown);
        assert_eq!(reconcile_three_way(&base, &l_move, &base), ReconcileAction::MoveRemote);
        assert_eq!(reconcile_three_way(&base, &base, &l_move), ReconcileAction::MoveLocal);
        assert_eq!(reconcile_three_way(&base, &absent, &base), ReconcileAction::DeleteRemote);
        assert_eq!(reconcile_three_way(&base, &base, &absent), ReconcileAction::DeleteLocal);
        assert_eq!(
            reconcile_three_way(&base, &l_edit, &r_edit),
            ReconcileAction::Conflict(ConflictKind::EditEdit)
        );
        assert_eq!(
            reconcile_three_way(&base, &l_edit, &absent),
            ReconcileAction::Conflict(ConflictKind::EditDelete)
        );
        assert_eq!(
            reconcile_three_way(&absent, &l_edit, &r_edit),
            ReconcileAction::Conflict(ConflictKind::NameCollision)
        );
        assert_eq!(
            conflict_copy_name("report.pdf", "conflict copy"),
            "report (conflict copy).pdf"
        );
        assert_eq!(conflict_copy_name("Makefile", "local"), "Makefile (local)");
    }

    proptest! {
        #[test]
        fn reconciler_converges_without_silent_data_loss(
            base in arb_snapshot(),
            local in arb_snapshot(),
            remote in arb_snapshot(),
        ) {
            let action = reconcile_three_way(&base, &local, &remote);

            // Property 1: Applying the decided action always converges local == remote
            // (or records an explicit conflict preserving both versions).
            let (next_base, next_local, next_remote) = match action {
                ReconcileAction::NoOp => {
                    prop_assert_eq!(&local, &remote);
                    (local.clone(), local.clone(), remote.clone())
                }
                ReconcileAction::PushUp
                | ReconcileAction::MoveRemote
                | ReconcileAction::DeleteRemote => {
                    // Only allowed when remote was unchanged from base.
                    prop_assert_eq!(&remote, &base);
                    (local.clone(), local.clone(), local.clone())
                }
                ReconcileAction::PullDown
                | ReconcileAction::MoveLocal
                | ReconcileAction::DeleteLocal => {
                    // Only allowed when local was unchanged from base.
                    prop_assert_eq!(&local, &base);
                    (remote.clone(), remote.clone(), remote.clone())
                }
                ReconcileAction::Conflict(_) => {
                    // Both sides must actually have diverged from base and from each other.
                    prop_assert_ne!(&local, &remote);
                    prop_assert_ne!(&local, &base);
                    prop_assert_ne!(&remote, &base);
                    // User resolution `keep_local` converges cleanly.
                    (local.clone(), local.clone(), local.clone())
                }
            };

            // Property 2: Idempotence after convergence.
            prop_assert_eq!(
                reconcile_three_way(&next_base, &next_local, &next_remote),
                ReconcileAction::NoOp
            );
        }
    }
}
