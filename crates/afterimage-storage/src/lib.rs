//! SQLite-backed recording sessions, deterministic event timelines, and replay reconstruction.

use afterimage_core::{
    FileActivityKind, FileEvent, FileFolderState, FileWarningKind, ProcessEvent, ProcessIdentity,
    ProcessSnapshot, TcpConnection, TcpConnectionIdentity, TcpEvent,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const MIGRATIONS: &[(i64, &str)] = &[
    (1, "CREATE TABLE sessions (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, started_at_ms INTEGER NOT NULL, ended_at_ms INTEGER);\nCREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE, observed_at_ms INTEGER NOT NULL, source TEXT NOT NULL, entity_key TEXT NOT NULL, kind TEXT NOT NULL, payload_json TEXT NOT NULL);"),
    (2, "CREATE INDEX events_session_time ON events(session_id, observed_at_ms, source, entity_key, kind);\nCREATE INDEX sessions_started_at ON sessions(started_at_ms DESC);"),
];

#[derive(Debug)]
pub enum StorageError {
    Sqlite(rusqlite::Error),
    Json(serde_json::Error),
    Io(std::io::Error),
    SessionNotFound(i64),
    SessionNotRecording(i64),
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sqlite(error) => write!(formatter, "database error: {error}"),
            Self::Json(error) => write!(formatter, "event serialization error: {error}"),
            Self::Io(error) => write!(formatter, "file error: {error}"),
            Self::SessionNotFound(id) => write!(formatter, "recording session {id} was not found"),
            Self::SessionNotRecording(id) => {
                write!(formatter, "recording session {id} is not active")
            }
        }
    }
}
impl std::error::Error for StorageError {}
impl From<rusqlite::Error> for StorageError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}
impl From<serde_json::Error> for StorageError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}
impl From<std::io::Error> for StorageError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

/// The collector event stored in a session. The event payload stays versioned through serde JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "source", content = "event", rename_all = "snake_case")]
pub enum RecordedPayload {
    Process(ProcessEvent),
    Tcp(TcpEvent),
    File(FileEvent),
}

impl RecordedPayload {
    pub fn observed_at_ms(&self) -> u64 {
        match self {
            Self::Process(event) => event.observed_at_ms(),
            Self::Tcp(event) => event.observed_at_ms(),
            Self::File(event) => event.observed_at_ms(),
        }
    }

    fn source_kind_key(&self) -> (&'static str, &'static str, String) {
        match self {
            Self::Process(event) => {
                let process = event.process();
                let kind = match event {
                    ProcessEvent::Started { .. } => "started",
                    ProcessEvent::Updated { .. } => "updated",
                    ProcessEvent::Exited { .. } => "exited",
                };
                (
                    "process",
                    kind,
                    format!(
                        "{:010}:{:020}",
                        process.identity.pid, process.identity.start_time
                    ),
                )
            }
            Self::Tcp(event) => match event {
                TcpEvent::Opened { connection, .. } => {
                    ("tcp", "opened", tcp_key(&connection.identity))
                }
                TcpEvent::Updated { connection, .. } => {
                    ("tcp", "updated", tcp_key(&connection.identity))
                }
                TcpEvent::Closed { connection, .. } => {
                    ("tcp", "closed", tcp_key(&connection.identity))
                }
                TcpEvent::CollectionStatus { warnings, .. } => {
                    ("tcp", "status", format!("status:{}", warnings.join("|")))
                }
            },
            Self::File(event) => match event {
                FileEvent::Activity {
                    folder,
                    kind,
                    path,
                    old_path,
                    ..
                } => {
                    let kind = match kind {
                        FileActivityKind::Created => "created",
                        FileActivityKind::Modified => "modified",
                        FileActivityKind::Deleted => "deleted",
                        FileActivityKind::Renamed => "renamed",
                    };
                    (
                        "file",
                        kind,
                        format!(
                            "{}|{}|{}",
                            folder.display(),
                            old_path
                                .as_deref()
                                .map_or_else(String::new, |path| path.display().to_string()),
                            path.display()
                        ),
                    )
                }
                FileEvent::FolderStatus { folder, state, .. } => (
                    "file",
                    match state {
                        FileFolderState::Watching => "folder_watching",
                        FileFolderState::Stopped => "folder_stopped",
                        FileFolderState::Error => "folder_error",
                    },
                    folder.display().to_string(),
                ),
                FileEvent::Warning { folder, kind, .. } => (
                    "file",
                    match kind {
                        FileWarningKind::WatcherError => "watcher_error",
                        FileWarningKind::BufferOverflow => "buffer_overflow",
                        FileWarningKind::RescanRequired => "rescan_required",
                    },
                    folder
                        .as_deref()
                        .map_or_else(|| "unknown".into(), |path| path.display().to_string()),
                ),
            },
        }
    }
}

fn tcp_key(identity: &TcpConnectionIdentity) -> String {
    format!(
        "{:?}|{}|{}|{}|{}|{}|{}|{}",
        identity.family,
        identity.local_addr,
        identity.local_scope_id,
        identity.local_port,
        identity.remote_addr,
        identity.remote_scope_id,
        identity.remote_port,
        identity.owning_pid.unwrap_or(0)
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSummary {
    pub id: i64,
    pub name: String,
    pub started_at_ms: u64,
    pub ended_at_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordedEvent {
    pub id: i64,
    pub session_id: i64,
    pub observed_at_ms: u64,
    pub source: String,
    pub entity_key: String,
    pub kind: String,
    pub payload_json: String,
}

impl RecordedEvent {
    pub fn decode(&self) -> Result<RecordedPayload, StorageError> {
        Ok(serde_json::from_str(&self.payload_json)?)
    }
}

/// Reconstructed process and connection state immediately after all events through the cursor.
#[derive(Debug, Default, Clone)]
pub struct ReplaySnapshot {
    pub processes: HashMap<ProcessIdentity, ProcessSnapshot>,
    pub connections: HashMap<TcpConnectionIdentity, TcpConnection>,
    pub collection_warnings: Vec<String>,
    pub file_events: Vec<FileEvent>,
}

/// Confidence for a session comparison claim. Unknown means the session contains no event proving absence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Observation {
    Present,
    ConfirmedAbsent,
    Unknown,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProcessDifference {
    pub identity: ProcessIdentity,
    pub state_a: Observation,
    pub state_b: Observation,
    pub metadata_changed: bool,
    pub process_a: Option<ProcessSnapshot>,
    pub process_b: Option<ProcessSnapshot>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SessionComparison {
    pub processes: Vec<ProcessDifference>,
    pub connections_added: Vec<TcpConnectionIdentity>,
    pub connections_removed: Vec<TcpConnectionIdentity>,
    pub tcp_coverage_a: bool,
    pub tcp_coverage_b: bool,
    pub file_events_only_a: Vec<FileEvent>,
    pub file_events_only_b: Vec<FileEvent>,
}

/// Compares positive observations and only asserts absence when an explicit exit/close was recorded.
pub fn compare_sessions(
    events_a: &[RecordedEvent],
    events_b: &[RecordedEvent],
) -> Result<SessionComparison, StorageError> {
    fn classify(
        events: &[RecordedEvent],
    ) -> Result<
        (
            HashMap<ProcessIdentity, (Observation, Option<ProcessSnapshot>)>,
            HashMap<TcpConnectionIdentity, Observation>,
            bool,
        ),
        StorageError,
    > {
        let mut processes = HashMap::new();
        let mut connections = HashMap::new();
        let mut tcp_coverage = false;
        for event in events {
            match event.decode()? {
                RecordedPayload::Process(
                    ProcessEvent::Started { process, .. } | ProcessEvent::Updated { process, .. },
                ) => {
                    processes.insert(process.identity, (Observation::Present, Some(process)));
                }
                RecordedPayload::Process(ProcessEvent::Exited { process, .. }) => {
                    processes.insert(process.identity, (Observation::ConfirmedAbsent, None));
                }
                RecordedPayload::Tcp(
                    TcpEvent::Opened { connection, .. } | TcpEvent::Updated { connection, .. },
                ) => {
                    connections.insert(connection.identity, Observation::Present);
                }
                RecordedPayload::Tcp(TcpEvent::Closed { connection, .. }) => {
                    connections.insert(connection.identity, Observation::ConfirmedAbsent);
                }
                RecordedPayload::Tcp(TcpEvent::CollectionStatus { warnings, .. }) => {
                    tcp_coverage |= warnings.is_empty()
                }
                _ => {}
            }
        }
        Ok((processes, connections, tcp_coverage))
    }
    let (a_processes, a_connections, tcp_coverage_a) = classify(events_a)?;
    let (b_processes, b_connections, tcp_coverage_b) = classify(events_b)?;
    let identities: std::collections::BTreeSet<_> = a_processes
        .keys()
        .chain(b_processes.keys())
        .copied()
        .collect();
    let processes = identities
        .into_iter()
        .map(|identity| {
            let (state_a, process_a) = a_processes
                .get(&identity)
                .cloned()
                .unwrap_or((Observation::Unknown, None));
            let (state_b, process_b) = b_processes
                .get(&identity)
                .cloned()
                .unwrap_or((Observation::Unknown, None));
            let metadata_changed = match (&process_a, &process_b) {
                (Some(a), Some(b)) => {
                    a.name != b.name
                        || a.parent_pid != b.parent_pid
                        || a.executable_path != b.executable_path
                        || a.access != b.access
                }
                _ => false,
            };
            ProcessDifference {
                identity,
                state_a,
                state_b,
                metadata_changed,
                process_a,
                process_b,
            }
        })
        .collect();
    let added = b_connections
        .iter()
        .filter(|(id, state)| {
            **state == Observation::Present
                && a_connections.get(id) == Some(&Observation::ConfirmedAbsent)
        })
        .map(|(id, _)| id.clone())
        .collect();
    let removed = a_connections
        .iter()
        .filter(|(id, state)| {
            **state == Observation::Present
                && b_connections.get(id) == Some(&Observation::ConfirmedAbsent)
        })
        .map(|(id, _)| id.clone())
        .collect();
    let file_activities =
        |rows: &[RecordedEvent]| -> Result<Vec<(String, FileEvent)>, StorageError> {
            let mut files = Vec::new();
            for row in rows {
                if let RecordedPayload::File(event @ FileEvent::Activity { .. }) = row.decode()? {
                    files.push((serde_json::to_string(&event)?, event));
                }
            }
            Ok(files)
        };
    let file_a = file_activities(events_a)?;
    let file_b = file_activities(events_b)?;
    let keys_a: std::collections::HashSet<_> = file_a.iter().map(|(key, _)| key.clone()).collect();
    let keys_b: std::collections::HashSet<_> = file_b.iter().map(|(key, _)| key.clone()).collect();
    let file_events_only_a = file_a
        .into_iter()
        .filter(|(key, _)| !keys_b.contains(key))
        .map(|(_, event)| event)
        .collect();
    let file_events_only_b = file_b
        .into_iter()
        .filter(|(key, _)| !keys_a.contains(key))
        .map(|(_, event)| event)
        .collect();
    Ok(SessionComparison {
        processes,
        connections_added: added,
        connections_removed: removed,
        tcp_coverage_a,
        tcp_coverage_b,
        file_events_only_a,
        file_events_only_b,
    })
}

/// SQLite event store with incremental, transactional schema migrations.
pub struct EventStore {
    connection: Connection,
}

impl EventStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let connection = Connection::open(path)?;
        Self::from_connection(connection)
    }

    pub fn open_in_memory() -> Result<Self, StorageError> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(connection: Connection) -> Result<Self, StorageError> {
        connection.busy_timeout(std::time::Duration::from_secs(2))?;
        connection.pragma_update(None, "foreign_keys", "ON")?;
        connection.execute_batch("CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL);")?;
        let mut store = Self { connection };
        store.migrate()?;
        Ok(store)
    }

    pub fn migrate(&mut self) -> Result<(), StorageError> {
        let current: i64 = self.connection.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            [],
            |row| row.get(0),
        )?;
        for (version, sql) in MIGRATIONS.iter().filter(|(version, _)| *version > current) {
            let transaction = self.connection.transaction()?;
            transaction.execute_batch(sql)?;
            transaction.execute(
                "INSERT INTO schema_migrations(version, applied_at_ms) VALUES (?1, ?2)",
                params![version, now_ms() as i64],
            )?;
            transaction.commit()?;
        }
        Ok(())
    }

    pub fn schema_version(&self) -> Result<i64, StorageError> {
        Ok(self.connection.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            [],
            |row| row.get(0),
        )?)
    }

    pub fn create_session(&mut self, name: &str, started_at_ms: u64) -> Result<i64, StorageError> {
        self.connection.execute(
            "INSERT INTO sessions(name, started_at_ms) VALUES (?1, ?2)",
            params![name.trim(), started_at_ms as i64],
        )?;
        Ok(self.connection.last_insert_rowid())
    }

    pub fn stop_session(&mut self, session_id: i64, ended_at_ms: u64) -> Result<(), StorageError> {
        let changed = self.connection.execute(
            "UPDATE sessions SET ended_at_ms = ?2 WHERE id = ?1 AND ended_at_ms IS NULL",
            params![session_id, ended_at_ms as i64],
        )?;
        if changed == 0 {
            if self.session(session_id)?.is_none() {
                return Err(StorageError::SessionNotFound(session_id));
            }
            return Err(StorageError::SessionNotRecording(session_id));
        }
        Ok(())
    }

    pub fn session(&self, session_id: i64) -> Result<Option<SessionSummary>, StorageError> {
        Ok(self
            .connection
            .query_row(
                "SELECT id, name, started_at_ms, ended_at_ms FROM sessions WHERE id = ?1",
                [session_id],
                |row| {
                    Ok(SessionSummary {
                        id: row.get(0)?,
                        name: row.get(1)?,
                        started_at_ms: row.get::<_, i64>(2)?.max(0) as u64,
                        ended_at_ms: row.get::<_, Option<i64>>(3)?.map(|time| time.max(0) as u64),
                    })
                },
            )
            .optional()?)
    }

    pub fn sessions(&self) -> Result<Vec<SessionSummary>, StorageError> {
        let mut statement = self.connection.prepare("SELECT id, name, started_at_ms, ended_at_ms FROM sessions ORDER BY started_at_ms DESC, id DESC")?;
        let rows = statement.query_map([], |row| {
            Ok(SessionSummary {
                id: row.get(0)?,
                name: row.get(1)?,
                started_at_ms: row.get::<_, i64>(2)?.max(0) as u64,
                ended_at_ms: row.get::<_, Option<i64>>(3)?.map(|time| time.max(0) as u64),
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn record(
        &mut self,
        session_id: i64,
        payload: &RecordedPayload,
    ) -> Result<RecordedEvent, StorageError> {
        self.record_batch(session_id, std::slice::from_ref(payload))?
            .into_iter()
            .next()
            .ok_or(StorageError::SessionNotRecording(session_id))
    }

    /// Commits a group of collected events atomically to keep high-volume recording responsive.
    pub fn record_batch(
        &mut self,
        session_id: i64,
        payloads: &[RecordedPayload],
    ) -> Result<Vec<RecordedEvent>, StorageError> {
        if payloads.is_empty() {
            return Ok(Vec::new());
        }
        let session_state: Option<Option<i64>> = self
            .connection
            .query_row(
                "SELECT ended_at_ms FROM sessions WHERE id = ?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        match session_state {
            None => return Err(StorageError::SessionNotFound(session_id)),
            Some(Some(_)) => return Err(StorageError::SessionNotRecording(session_id)),
            Some(None) => {}
        }
        let prepared: Vec<_> = payloads
            .iter()
            .map(|payload| {
                let serialized = serde_json::to_string(payload)?;
                let (source, kind, entity_key) = payload.source_kind_key();
                Ok((
                    payload.observed_at_ms(),
                    source,
                    entity_key,
                    kind,
                    serialized,
                ))
            })
            .collect::<Result<_, serde_json::Error>>()?;
        let transaction = self.connection.transaction()?;
        let mut recorded = Vec::with_capacity(prepared.len());
        {
            let mut statement = transaction.prepare("INSERT INTO events(session_id, observed_at_ms, source, entity_key, kind, payload_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6)")?;
            for (observed_at_ms, source, entity_key, kind, serialized) in prepared {
                statement.execute(params![
                    session_id,
                    observed_at_ms as i64,
                    source,
                    entity_key,
                    kind,
                    serialized
                ])?;
                recorded.push(RecordedEvent {
                    id: transaction.last_insert_rowid(),
                    session_id,
                    observed_at_ms,
                    source: source.into(),
                    entity_key,
                    kind: kind.into(),
                    payload_json: serialized,
                });
            }
        }
        transaction.commit()?;
        Ok(recorded)
    }

    pub fn record_process(
        &mut self,
        session_id: i64,
        event: &ProcessEvent,
    ) -> Result<RecordedEvent, StorageError> {
        self.record(session_id, &RecordedPayload::Process(event.clone()))
    }

    pub fn record_tcp(
        &mut self,
        session_id: i64,
        event: &TcpEvent,
    ) -> Result<RecordedEvent, StorageError> {
        self.record(session_id, &RecordedPayload::Tcp(event.clone()))
    }

    pub fn events(&self, session_id: i64) -> Result<Vec<RecordedEvent>, StorageError> {
        let mut statement = self.connection.prepare("SELECT id, session_id, observed_at_ms, source, entity_key, kind, payload_json FROM events WHERE session_id = ?1 ORDER BY observed_at_ms ASC, source ASC, entity_key ASC, kind ASC, payload_json ASC")?;
        let rows = statement.query_map([session_id], row_to_event)?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn search_events(
        &self,
        session_id: i64,
        query: &str,
    ) -> Result<Vec<RecordedEvent>, StorageError> {
        let events = self.events(session_id)?;
        let query = query.trim().to_lowercase();
        if query.is_empty() {
            return Ok(events);
        }
        Ok(events
            .into_iter()
            .filter(|event| {
                format!(
                    "{} {} {} {}",
                    event.source, event.kind, event.entity_key, event.payload_json
                )
                .to_lowercase()
                .contains(&query)
            })
            .collect())
    }

    pub fn reconstruct_at(
        &self,
        session_id: i64,
        cursor_ms: u64,
    ) -> Result<ReplaySnapshot, StorageError> {
        reconstruct(&self.events(session_id)?, cursor_ms)
    }

    pub fn export_session(
        &self,
        session_id: i64,
        path: impl AsRef<Path>,
    ) -> Result<PathBuf, StorageError> {
        let session = self
            .session(session_id)?
            .ok_or(StorageError::SessionNotFound(session_id))?;
        let export = SessionExport {
            format_version: 1,
            session,
            events: self.events(session_id)?,
        };
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, serde_json::to_vec_pretty(&export)?)?;
        Ok(path.to_path_buf())
    }
}

#[derive(Debug, Serialize)]
struct SessionExport {
    format_version: u32,
    session: SessionSummary,
    events: Vec<RecordedEvent>,
}

fn row_to_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<RecordedEvent> {
    Ok(RecordedEvent {
        id: row.get(0)?,
        session_id: row.get(1)?,
        observed_at_ms: row.get::<_, i64>(2)?.max(0) as u64,
        source: row.get(3)?,
        entity_key: row.get(4)?,
        kind: row.get(5)?,
        payload_json: row.get(6)?,
    })
}

/// Replays events deterministically through the requested observation timestamp (inclusive).
pub fn reconstruct(
    events: &[RecordedEvent],
    cursor_ms: u64,
) -> Result<ReplaySnapshot, StorageError> {
    let mut snapshot = ReplaySnapshot::default();
    let mut ordered: Vec<_> = events
        .iter()
        .filter(|event| event.observed_at_ms <= cursor_ms)
        .collect();
    ordered.sort_by(|a, b| {
        (
            &a.observed_at_ms,
            &a.source,
            &a.entity_key,
            &a.kind,
            &a.payload_json,
        )
            .cmp(&(
                &b.observed_at_ms,
                &b.source,
                &b.entity_key,
                &b.kind,
                &b.payload_json,
            ))
    });
    for event in ordered {
        match event.decode()? {
            RecordedPayload::Process(
                ProcessEvent::Started { process, .. } | ProcessEvent::Updated { process, .. },
            ) => {
                snapshot.processes.insert(process.identity, process);
            }
            RecordedPayload::Process(ProcessEvent::Exited { process, .. }) => {
                snapshot.processes.remove(&process.identity);
            }
            RecordedPayload::Tcp(
                TcpEvent::Opened { connection, .. } | TcpEvent::Updated { connection, .. },
            ) => {
                snapshot
                    .connections
                    .insert(connection.identity.clone(), connection);
            }
            RecordedPayload::Tcp(TcpEvent::Closed { connection, .. }) => {
                snapshot.connections.remove(&connection.identity);
            }
            RecordedPayload::Tcp(TcpEvent::CollectionStatus { warnings, .. }) => {
                snapshot.collection_warnings = warnings;
            }
            RecordedPayload::File(file_event) => snapshot.file_events.push(file_event),
        }
    }
    Ok(snapshot)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use afterimage_core::{
        FileActivityKind, FileEvent, ProcessAccess, TcpConnectionIdentity, TcpFamily, TcpState,
    };
    use std::net::{IpAddr, Ipv4Addr};

    fn process(pid: u32) -> ProcessSnapshot {
        ProcessSnapshot {
            identity: ProcessIdentity {
                pid,
                start_time: 100,
            },
            parent_pid: Some(1),
            name: format!("fixture-{pid}"),
            executable_path: None,
            cpu_usage_percent: 4.0,
            memory_bytes: 4096,
            access: ProcessAccess::Partial,
        }
    }
    fn tcp() -> TcpConnection {
        TcpConnection {
            identity: TcpConnectionIdentity {
                family: TcpFamily::Ipv4,
                local_addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
                local_scope_id: 0,
                local_port: 51000,
                remote_addr: IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
                remote_scope_id: 0,
                remote_port: 443,
                owning_pid: Some(5),
            },
            state: TcpState::Established,
        }
    }

    #[test]
    fn migrates_creates_session_records_searches_and_replays_fixtures() {
        let mut store = EventStore::open_in_memory().unwrap();
        assert_eq!(store.schema_version().unwrap(), 2);
        assert_eq!(store.migrate().unwrap(), ());
        let session = store.create_session("fixture", 100).unwrap();
        let process = process(5);
        store
            .record_process(
                session,
                &ProcessEvent::Started {
                    observed_at_ms: 110,
                    process: process.clone(),
                },
            )
            .unwrap();
        store
            .record_tcp(
                session,
                &TcpEvent::Opened {
                    observed_at_ms: 120,
                    connection: tcp(),
                },
            )
            .unwrap();
        let file_event = FileEvent::Activity {
            observed_at_ms: 125,
            folder: PathBuf::from(r"C:\watched"),
            kind: FileActivityKind::Renamed,
            path: PathBuf::from(r"C:\watched\new.txt"),
            old_path: Some(PathBuf::from(r"C:\watched\old.txt")),
            is_directory: Some(false),
        };
        store
            .record(session, &RecordedPayload::File(file_event.clone()))
            .unwrap();
        store
            .record_tcp(
                session,
                &TcpEvent::Closed {
                    observed_at_ms: 130,
                    connection: tcp(),
                },
            )
            .unwrap();
        assert_eq!(store.search_events(session, "fixture-5").unwrap().len(), 1);
        let before_close = store.reconstruct_at(session, 125).unwrap();
        assert!(before_close.processes.contains_key(&process.identity));
        assert_eq!(before_close.connections.len(), 1);
        assert_eq!(before_close.file_events, vec![file_event]);
        let after_close = store.reconstruct_at(session, 130).unwrap();
        assert!(after_close.connections.is_empty());
        assert!(after_close.processes.contains_key(&process.identity));
        store
            .record_process(
                session,
                &ProcessEvent::Exited {
                    observed_at_ms: 135,
                    process: process.clone(),
                },
            )
            .unwrap();
        let after_exit = store.reconstruct_at(session, 135).unwrap();
        assert!(!after_exit.processes.contains_key(&process.identity));
        store.stop_session(session, 140).unwrap();
        assert!(matches!(
            store.record_process(
                session,
                &ProcessEvent::Started {
                    observed_at_ms: 150,
                    process
                }
            ),
            Err(StorageError::SessionNotRecording(_))
        ));
        let export_path = std::env::temp_dir().join(format!(
            "afterimage-session-{}-{}.json",
            std::process::id(),
            now_ms()
        ));
        store.export_session(session, &export_path).unwrap();
        let exported = fs::read_to_string(&export_path).unwrap();
        assert!(exported.contains("format_version"));
        assert!(exported.contains("payload_json"));
        fs::remove_file(export_path).unwrap();

        store
            .connection
            .execute("DROP INDEX events_session_time", [])
            .unwrap();
        store
            .connection
            .execute("DROP INDEX sessions_started_at", [])
            .unwrap();
        store
            .connection
            .execute("DELETE FROM schema_migrations WHERE version = 2", [])
            .unwrap();
        assert_eq!(store.schema_version().unwrap(), 1);
        store.migrate().unwrap();
        assert_eq!(store.schema_version().unwrap(), 2);
    }

    #[test]
    fn compares_positive_observations_and_preserves_unknown_absence() {
        use afterimage_core::{FileActivityKind, FileEvent, TcpEvent};
        let mut store = EventStore::open_in_memory().unwrap();
        let a = store.create_session("A", 1).unwrap();
        let b = store.create_session("B", 1).unwrap();
        let common_a = process(5);
        let mut common_b = common_a.clone();
        common_b.name = "renamed.exe".into();
        let only_a = process(6);
        let only_b = process(7);
        let mut tcp_added = tcp();
        tcp_added.identity.local_port = 52000;
        let payload_a = vec![
            RecordedPayload::Process(ProcessEvent::Started {
                observed_at_ms: 10,
                process: common_a.clone(),
            }),
            RecordedPayload::Process(ProcessEvent::Started {
                observed_at_ms: 11,
                process: only_a.clone(),
            }),
            RecordedPayload::Tcp(TcpEvent::Opened {
                observed_at_ms: 12,
                connection: tcp(),
            }),
            RecordedPayload::Tcp(TcpEvent::Closed {
                observed_at_ms: 13,
                connection: tcp_added.clone(),
            }),
            RecordedPayload::Tcp(TcpEvent::CollectionStatus {
                observed_at_ms: 14,
                warnings: vec![],
            }),
            RecordedPayload::File(FileEvent::Activity {
                observed_at_ms: 15,
                folder: PathBuf::from(r"C:\watch"),
                kind: FileActivityKind::Created,
                path: PathBuf::from(r"C:\watch\a.txt"),
                old_path: None,
                is_directory: Some(false),
            }),
        ];
        let payload_b = vec![
            RecordedPayload::Process(ProcessEvent::Updated {
                observed_at_ms: 20,
                process: common_b,
            }),
            RecordedPayload::Process(ProcessEvent::Exited {
                observed_at_ms: 21,
                process: only_a,
            }),
            RecordedPayload::Process(ProcessEvent::Started {
                observed_at_ms: 22,
                process: only_b,
            }),
            RecordedPayload::Tcp(TcpEvent::Closed {
                observed_at_ms: 22,
                connection: tcp(),
            }),
            RecordedPayload::Tcp(TcpEvent::Opened {
                observed_at_ms: 23,
                connection: tcp_added.clone(),
            }),
            RecordedPayload::Tcp(TcpEvent::CollectionStatus {
                observed_at_ms: 24,
                warnings: vec![],
            }),
            RecordedPayload::File(FileEvent::Activity {
                observed_at_ms: 25,
                folder: PathBuf::from(r"C:\watch"),
                kind: FileActivityKind::Deleted,
                path: PathBuf::from(r"C:\watch\b.txt"),
                old_path: None,
                is_directory: Some(false),
            }),
        ];
        store.record_batch(a, &payload_a).unwrap();
        store.record_batch(b, &payload_b).unwrap();
        let comparison =
            compare_sessions(&store.events(a).unwrap(), &store.events(b).unwrap()).unwrap();
        assert!(comparison.processes.iter().any(|d| d.identity.pid == 5
            && d.state_a == Observation::Present
            && d.state_b == Observation::Present
            && d.metadata_changed));
        assert!(comparison.processes.iter().any(|d| d.identity.pid == 6
            && d.state_a == Observation::Present
            && d.state_b == Observation::ConfirmedAbsent));
        assert!(comparison.processes.iter().any(|d| d.identity.pid == 7
            && d.state_a == Observation::Unknown
            && d.state_b == Observation::Present));
        assert_eq!(comparison.connections_added, vec![tcp_added.identity]);
        assert_eq!(comparison.connections_removed, vec![tcp().identity]);
        assert!(comparison.tcp_coverage_a && comparison.tcp_coverage_b);
        assert_eq!(comparison.file_events_only_a.len(), 1);
        assert_eq!(comparison.file_events_only_b.len(), 1);
    }

    #[test]
    fn timeline_order_is_deterministic_for_equal_timestamps() {
        let mut store = EventStore::open_in_memory().unwrap();
        let session = store.create_session("order", 1).unwrap();
        let p2 = process(2);
        let p1 = process(1);
        store
            .record_batch(
                session,
                &[
                    RecordedPayload::Process(ProcessEvent::Started {
                        observed_at_ms: 10,
                        process: p2,
                    }),
                    RecordedPayload::Process(ProcessEvent::Started {
                        observed_at_ms: 10,
                        process: p1,
                    }),
                ],
            )
            .unwrap();
        let events = store.events(session).unwrap();
        assert_eq!(events[0].entity_key, "0000000001:00000000000000000100");
        assert_eq!(events[1].entity_key, "0000000002:00000000000000000100");
    }

    #[cfg(windows)]
    #[test]
    fn records_and_replays_real_collector_events() {
        use afterimage_platform::{SysinfoProcessSource, TcpTableSource};
        let mut processes = SysinfoProcessSource::new().unwrap();
        let live_process = processes
            .refresh()
            .into_iter()
            .next()
            .expect("Windows process inventory should include at least one process");
        let mut tcp_source = TcpTableSource::new();
        let tcp_snapshot = tcp_source.refresh();
        let mut store = EventStore::open_in_memory().unwrap();
        let session = store.create_session("live fixture", 1).unwrap();
        store
            .record_process(
                session,
                &ProcessEvent::Started {
                    observed_at_ms: 2,
                    process: live_process.clone(),
                },
            )
            .unwrap();
        if let Some(connection) = tcp_snapshot.connections.first() {
            store
                .record_tcp(
                    session,
                    &TcpEvent::Opened {
                        observed_at_ms: 3,
                        connection: connection.clone(),
                    },
                )
                .unwrap();
        }
        let replay = store.reconstruct_at(session, 3).unwrap();
        assert!(replay.processes.contains_key(&live_process.identity));
        if let Some(connection) = tcp_snapshot.connections.first() {
            assert!(replay.connections.contains_key(&connection.identity));
        }
    }
}
