//! UI-independent vocabulary shared by AFTERIMAGE crates.

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// A destination in the desktop application's primary navigation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum AppSection {
    #[default]
    Home,
    Processes,
    Network,
    LiveMap,
    Timeline,
    FileActivity,
    Comparison,
    Graph,
    Collectors,
    Settings,
}

impl AppSection {
    /// All navigation destinations in display order.
    pub const ALL: [Self; 10] = [
        Self::Home,
        Self::Processes,
        Self::Network,
        Self::LiveMap,
        Self::Timeline,
        Self::FileActivity,
        Self::Comparison,
        Self::Graph,
        Self::Collectors,
        Self::Settings,
    ];

    /// Human-readable navigation label.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Home => "Home",
            Self::Processes => "Processes",
            Self::Network => "Network",
            Self::LiveMap => "Live Map",
            Self::Timeline => "Timeline",
            Self::FileActivity => "File Activity",
            Self::Comparison => "Compare Sessions",
            Self::Graph => "Graph",
            Self::Collectors => "Collectors",
            Self::Settings => "Settings",
        }
    }

    /// Placeholder text shown until the destination is implemented.
    pub const fn placeholder(self) -> &'static str {
        match self {
            Self::Home => "Your workspace overview will appear here.",
            Self::Processes => "Live process explorer.",
            Self::Network => "Live TCP connection explorer.",
            Self::LiveMap => "Live process and network map.",
            Self::Timeline => "Record and replay collector sessions.",
            Self::FileActivity => "Monitor explicitly selected folders.",
            Self::Comparison => "Compare two saved recording sessions.",
            Self::Graph => "Graph exploration is not implemented yet.",
            Self::Collectors => "Collector management is not implemented yet.",
            Self::Settings => "Application settings are not implemented yet.",
        }
    }
}

/// Stable identity for one process lifetime. A PID may be reused after a process exits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub pid: u32,
    /// Unix timestamp in seconds reported by the operating system.
    pub start_time: u64,
}

/// How complete the operating system's metadata for a process is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProcessAccess {
    Complete,
    Partial,
}

/// Most recently observed state for one process. Memory is measured in bytes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcessSnapshot {
    pub identity: ProcessIdentity,
    pub parent_pid: Option<u32>,
    pub name: String,
    pub executable_path: Option<PathBuf>,
    pub cpu_usage_percent: f32,
    pub memory_bytes: u64,
    pub access: ProcessAccess,
}

/// Normalized process lifecycle or refresh event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ProcessEvent {
    Started {
        observed_at_ms: u64,
        process: ProcessSnapshot,
    },
    Updated {
        observed_at_ms: u64,
        process: ProcessSnapshot,
    },
    Exited {
        observed_at_ms: u64,
        process: ProcessSnapshot,
    },
}

impl ProcessEvent {
    /// Returns the event timestamp in Unix epoch milliseconds.
    pub const fn observed_at_ms(&self) -> u64 {
        match self {
            Self::Started { observed_at_ms, .. }
            | Self::Updated { observed_at_ms, .. }
            | Self::Exited { observed_at_ms, .. } => *observed_at_ms,
        }
    }

    /// Returns the process state attached to this event. Exited events contain the final known snapshot.
    pub const fn process(&self) -> &ProcessSnapshot {
        match self {
            Self::Started { process, .. }
            | Self::Updated { process, .. }
            | Self::Exited { process, .. } => process,
        }
    }
}

/// Address family returned by the Windows TCP endpoint tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TcpFamily {
    Ipv4,
    Ipv6,
}

impl TcpFamily {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Ipv4 => "IPv4",
            Self::Ipv6 => "IPv6",
        }
    }
}

/// Windows TCP state, preserving values unknown to this version of AFTERIMAGE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TcpState {
    Closed,
    Listen,
    SynSent,
    SynReceived,
    Established,
    FinWait1,
    FinWait2,
    CloseWait,
    Closing,
    LastAck,
    TimeWait,
    DeleteTcb,
    Unknown(u32),
}

impl TcpState {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Closed => "CLOSED",
            Self::Listen => "LISTEN",
            Self::SynSent => "SYN_SENT",
            Self::SynReceived => "SYN_RECEIVED",
            Self::Established => "ESTABLISHED",
            Self::FinWait1 => "FIN_WAIT_1",
            Self::FinWait2 => "FIN_WAIT_2",
            Self::CloseWait => "CLOSE_WAIT",
            Self::Closing => "CLOSING",
            Self::LastAck => "LAST_ACK",
            Self::TimeWait => "TIME_WAIT",
            Self::DeleteTcb => "DELETE_TCB",
            Self::Unknown(_) => "UNKNOWN",
        }
    }
}

/// Identity of one observed TCP endpoint. Including the owner PID distinguishes local listeners.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TcpConnectionIdentity {
    pub family: TcpFamily,
    pub local_addr: std::net::IpAddr,
    pub local_scope_id: u32,
    pub local_port: u16,
    pub remote_addr: std::net::IpAddr,
    pub remote_scope_id: u32,
    pub remote_port: u16,
    pub owning_pid: Option<u32>,
}

/// Current TCP endpoint data from the operating system.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TcpConnection {
    pub identity: TcpConnectionIdentity,
    pub state: TcpState,
}

/// Normalized connection lifecycle event or collection health update.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TcpEvent {
    Opened {
        observed_at_ms: u64,
        connection: TcpConnection,
    },
    Updated {
        observed_at_ms: u64,
        connection: TcpConnection,
    },
    Closed {
        observed_at_ms: u64,
        connection: TcpConnection,
    },
    CollectionStatus {
        observed_at_ms: u64,
        warnings: Vec<String>,
    },
}

impl TcpEvent {
    pub const fn observed_at_ms(&self) -> u64 {
        match self {
            Self::Opened { observed_at_ms, .. }
            | Self::Updated { observed_at_ms, .. }
            | Self::Closed { observed_at_ms, .. }
            | Self::CollectionStatus { observed_at_ms, .. } => *observed_at_ms,
        }
    }
}

/// Normalized file operation captured inside an explicitly monitored folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FileActivityKind {
    Created,
    Modified,
    Deleted,
    Renamed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FileFolderState {
    Watching,
    Stopped,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FileWarningKind {
    WatcherError,
    BufferOverflow,
    RescanRequired,
}

/// Normalized folder status, file activity, or watcher warning for recording and replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileEvent {
    Activity {
        observed_at_ms: u64,
        folder: PathBuf,
        kind: FileActivityKind,
        path: PathBuf,
        old_path: Option<PathBuf>,
        is_directory: Option<bool>,
    },
    FolderStatus {
        observed_at_ms: u64,
        folder: PathBuf,
        state: FileFolderState,
        message: Option<String>,
    },
    Warning {
        observed_at_ms: u64,
        folder: Option<PathBuf>,
        kind: FileWarningKind,
        message: String,
    },
}

impl FileEvent {
    pub const fn observed_at_ms(&self) -> u64 {
        match self {
            Self::Activity { observed_at_ms, .. }
            | Self::FolderStatus { observed_at_ms, .. }
            | Self::Warning { observed_at_ms, .. } => *observed_at_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AppSection, ProcessAccess, ProcessEvent, ProcessIdentity, ProcessSnapshot, TcpFamily,
        TcpState,
    };
    use std::path::PathBuf;

    #[test]
    fn navigation_has_unique_labels_and_placeholders() {
        let labels: Vec<_> = AppSection::ALL
            .iter()
            .map(|section| section.label())
            .collect();
        let placeholders: Vec<_> = AppSection::ALL
            .iter()
            .map(|section| section.placeholder())
            .collect();
        assert_eq!(labels.len(), 10);
        assert_eq!(
            labels
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            10
        );
        assert!(placeholders.iter().all(|text| !text.is_empty()));
    }

    #[test]
    fn tcp_state_and_family_labels_are_stable() {
        assert_eq!(TcpFamily::Ipv4.label(), "IPv4");
        assert_eq!(TcpFamily::Ipv6.label(), "IPv6");
        assert_eq!(TcpState::Established.label(), "ESTABLISHED");
        assert_eq!(TcpState::Unknown(99).label(), "UNKNOWN");
    }

    #[test]
    fn process_identity_includes_start_time_and_events_expose_snapshot() {
        let first = ProcessIdentity {
            pid: 42,
            start_time: 100,
        };
        let reused = ProcessIdentity {
            pid: 42,
            start_time: 101,
        };
        assert_ne!(first, reused);
        let process = ProcessSnapshot {
            identity: first,
            parent_pid: Some(1),
            name: "worker".into(),
            executable_path: Some(PathBuf::from("worker.exe")),
            cpu_usage_percent: 2.0,
            memory_bytes: 4096,
            access: ProcessAccess::Complete,
        };
        let event = ProcessEvent::Exited {
            observed_at_ms: 500,
            process,
        };
        assert_eq!(event.observed_at_ms(), 500);
        assert_eq!(event.process().identity, first);
    }
}
