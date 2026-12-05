//! Explicit-folder, recursive filesystem monitoring with normalization and duplicate suppression.

use afterimage_core::{FileActivityKind, FileEvent, FileFolderState, FileWarningKind};
use notify_debouncer_full::{
    new_debouncer,
    notify::RecommendedWatcher,
    notify::{event::ModifyKind, ErrorKind as NotifyErrorKind, Event, EventKind, RecursiveMode},
    DebounceEventResult, Debouncer, RecommendedCache,
};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::mpsc, task::JoinError, time};
use tokio_util::sync::CancellationToken;

const DEBOUNCE_WINDOW: Duration = Duration::from_millis(180);
const DUPLICATE_WINDOW_MS: u64 = 750;
const INTERNAL_EVENT_CAPACITY: usize = 8192;

#[derive(Debug, Clone)]
pub enum FileWatchCommand {
    Add(PathBuf),
    Remove(PathBuf),
}

#[derive(Debug)]
pub enum FileMonitorError {
    Watcher(String),
    EventTask(JoinError),
}
impl std::fmt::Display for FileMonitorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Watcher(error) => write!(f, "file watcher initialization failed: {error}"),
            Self::EventTask(error) => write!(f, "file watcher callback task failed: {error}"),
        }
    }
}
impl std::error::Error for FileMonitorError {}

/// Owns one notify watcher shared by explicitly selected folders.
pub struct FileMonitor {
    debouncer: Debouncer<RecommendedWatcher, RecommendedCache>,
    event_rx: mpsc::Receiver<DebounceEventResult>,
    output: mpsc::Sender<FileEvent>,
    roots: HashSet<PathBuf>,
    overflow_count: Arc<AtomicUsize>,
    normalizer: FileEventNormalizer,
}

impl FileMonitor {
    pub fn new(output: mpsc::Sender<FileEvent>) -> Result<Self, FileMonitorError> {
        let (event_tx, event_rx) = mpsc::channel(INTERNAL_EVENT_CAPACITY);
        let overflow_count = Arc::new(AtomicUsize::new(0));
        let callback_overflow = overflow_count.clone();
        let debouncer = new_debouncer(DEBOUNCE_WINDOW, None, move |result: DebounceEventResult| {
            if event_tx.try_send(result).is_err() {
                callback_overflow.fetch_add(1, Ordering::Relaxed);
            }
        })
        .map_err(|error| FileMonitorError::Watcher(error.to_string()))?;
        Ok(Self {
            debouncer,
            event_rx,
            output,
            roots: HashSet::new(),
            overflow_count,
            normalizer: FileEventNormalizer::default(),
        })
    }

    /// Runs until cancelled or the command channel closes. Only user-selected roots are watched.
    pub async fn run(
        mut self,
        mut commands: mpsc::Receiver<FileWatchCommand>,
        cancellation: CancellationToken,
    ) -> Result<(), FileMonitorError> {
        let mut overflow_tick = time::interval(Duration::from_millis(100));
        overflow_tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                command = commands.recv() => match command {
                    Some(FileWatchCommand::Add(path)) => self.add_folder(path).await,
                    Some(FileWatchCommand::Remove(path)) => self.remove_folder(path).await,
                    None => return Ok(()),
                },
                result = self.event_rx.recv() => match result {
                    Some(Ok(events)) => self.handle_events(events).await?,
                    Some(Err(errors)) => {
                        for error in errors {
                            let message = error.to_string();
                            let folder = error.paths.iter().find_map(|path| self.root_for(path));
                            let kind = match error.kind {
                                NotifyErrorKind::Io(ref io_error) if io_error.raw_os_error() == Some(1022) => FileWarningKind::BufferOverflow,
                                _ => FileWarningKind::WatcherError,
                            };
                            self.send(FileEvent::Warning { observed_at_ms: now_ms(), folder, kind, message }).await?;
                        }
                    }
                    None => return Ok(()),
                },
                _ = overflow_tick.tick() => {
                    let dropped = self.overflow_count.swap(0, Ordering::Relaxed);
                    if dropped > 0 {
                        self.send(FileEvent::Warning {
                            observed_at_ms: now_ms(), folder: None, kind: FileWarningKind::BufferOverflow,
                            message: format!("File notification buffer overflowed; {dropped} notification batch(es) may have been lost. Recheck the selected folders."),
                        }).await?;
                    }
                }
            }
        }
    }

    async fn add_folder(&mut self, requested: PathBuf) {
        let canonical = match requested.canonicalize() {
            Ok(path) if path.is_dir() => path,
            Ok(path) => {
                self.folder_status(
                    path,
                    FileFolderState::Error,
                    Some("Selected path is not a folder".into()),
                )
                .await;
                return;
            }
            Err(error) => {
                self.folder_status(
                    requested,
                    FileFolderState::Error,
                    Some(format!("Cannot access selected folder: {error}")),
                )
                .await;
                return;
            }
        };
        if let Err(message) = validate_root(&canonical, &self.roots) {
            self.folder_status(canonical, FileFolderState::Error, Some(message.into()))
                .await;
            return;
        }
        if self.roots.contains(&canonical) {
            self.folder_status(
                canonical,
                FileFolderState::Watching,
                Some("Folder is already watched".into()),
            )
            .await;
            return;
        }
        match self.debouncer.watch(&canonical, RecursiveMode::Recursive) {
            Ok(()) => {
                self.roots.insert(canonical.clone());
                self.folder_status(canonical, FileFolderState::Watching, None)
                    .await;
            }
            Err(error) => {
                self.folder_status(
                    canonical,
                    FileFolderState::Error,
                    Some(format!("Could not watch folder: {error}")),
                )
                .await
            }
        }
    }

    async fn remove_folder(&mut self, requested: PathBuf) {
        let canonical = requested.canonicalize().unwrap_or(requested);
        if !self.roots.contains(&canonical) {
            self.folder_status(
                canonical,
                FileFolderState::Error,
                Some("Folder is not currently watched".into()),
            )
            .await;
            return;
        }
        match self.debouncer.unwatch(&canonical) {
            Ok(()) => {
                self.roots.remove(&canonical);
                self.folder_status(canonical, FileFolderState::Stopped, None)
                    .await;
            }
            Err(error) => {
                self.folder_status(
                    canonical,
                    FileFolderState::Error,
                    Some(format!("Could not stop folder watcher: {error}")),
                )
                .await
            }
        }
    }

    fn root_for(&self, path: &Path) -> Option<PathBuf> {
        self.roots
            .iter()
            .filter(|root| path.starts_with(root))
            .max_by_key(|root| root.components().count())
            .cloned()
    }

    async fn handle_events(
        &mut self,
        events: Vec<notify_debouncer_full::DebouncedEvent>,
    ) -> Result<(), FileMonitorError> {
        for debounced in events {
            let event = debounced.event;
            let timestamp = now_ms();
            if event.need_rescan() {
                let root = event.paths.iter().find_map(|path| self.root_for(path));
                self.send(FileEvent::Warning { observed_at_ms: timestamp, folder: root, kind: FileWarningKind::RescanRequired, message: "The operating system reported missed file notifications; some changes may be absent from this timeline.".into() }).await?;
            }
            for root in self
                .roots
                .iter()
                .filter(|root| event.paths.iter().any(|path| path.starts_with(root)))
                .cloned()
                .collect::<Vec<_>>()
            {
                for normalized in normalize_event(&root, &event, timestamp) {
                    self.send(normalized).await?;
                }
            }
        }
        Ok(())
    }

    async fn folder_status(
        &self,
        folder: PathBuf,
        state: FileFolderState,
        message: Option<String>,
    ) {
        let _ = self
            .output
            .send(FileEvent::FolderStatus {
                observed_at_ms: now_ms(),
                folder: display_path(&folder),
                state,
                message,
            })
            .await;
    }

    async fn send(&mut self, event: FileEvent) -> Result<(), FileMonitorError> {
        if self.normalizer.accept(&event) {
            self.output
                .send(event)
                .await
                .map_err(|error| FileMonitorError::Watcher(error.to_string()))?;
        }
        Ok(())
    }
}

fn validate_root(path: &Path, roots: &HashSet<PathBuf>) -> Result<(), &'static str> {
    if path.parent().is_none() {
        return Err("Filesystem roots cannot be watched; choose a specific folder");
    }
    if roots
        .iter()
        .any(|root| path.starts_with(root) || root.starts_with(path))
    {
        return Err("Folder overlaps an existing watch; remove the other watch first");
    }
    Ok(())
}

fn normalize_event(root: &Path, event: &Event, observed_at_ms: u64) -> Vec<FileEvent> {
    let mut normalized = Vec::new();
    match event.kind {
        EventKind::Create(_) => {
            for path in event.paths.iter().filter(|path| path.starts_with(root)) {
                normalized.push(activity(
                    root,
                    FileActivityKind::Created,
                    path.clone(),
                    None,
                    observed_at_ms,
                ));
            }
        }
        EventKind::Remove(_) => {
            for path in event.paths.iter().filter(|path| path.starts_with(root)) {
                normalized.push(activity(
                    root,
                    FileActivityKind::Deleted,
                    path.clone(),
                    None,
                    observed_at_ms,
                ));
            }
        }
        EventKind::Modify(ModifyKind::Name(_)) if event.paths.len() >= 2 => {
            let old = event.paths[0].clone();
            let new = event.paths[event.paths.len() - 1].clone();
            if old.starts_with(root) || new.starts_with(root) {
                normalized.push(activity(
                    root,
                    FileActivityKind::Renamed,
                    new,
                    Some(old),
                    observed_at_ms,
                ));
            }
        }
        EventKind::Modify(_) => {
            for path in event.paths.iter().filter(|path| path.starts_with(root)) {
                normalized.push(activity(
                    root,
                    FileActivityKind::Modified,
                    path.clone(),
                    None,
                    observed_at_ms,
                ));
            }
        }
        _ => {}
    }
    normalized
}

fn display_path(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let value = path.to_string_lossy();
        if let Some(rest) = value.strip_prefix("\\\\?\\") {
            if let Some(unc) = rest.strip_prefix("UNC\\") {
                return PathBuf::from(format!("\\\\{unc}"));
            }
            return PathBuf::from(rest);
        }
    }
    path.to_path_buf()
}

fn activity(
    root: &Path,
    kind: FileActivityKind,
    path: PathBuf,
    old_path: Option<PathBuf>,
    observed_at_ms: u64,
) -> FileEvent {
    // Metadata only; file contents are never opened or read.
    let is_directory = std::fs::symlink_metadata(&path)
        .ok()
        .map(|metadata| metadata.is_dir());
    FileEvent::Activity {
        observed_at_ms,
        folder: display_path(root),
        kind,
        path: display_path(&path),
        old_path: old_path.as_deref().map(display_path),
        is_directory,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DuplicateKey {
    folder: PathBuf,
    kind: FileActivityKind,
    path: PathBuf,
    old_path: Option<PathBuf>,
}

#[derive(Default)]
pub struct FileEventNormalizer {
    seen: HashMap<DuplicateKey, u64>,
}

impl FileEventNormalizer {
    /// Rejects repeated notifications for the same operation within a short debounce window.
    pub fn accept(&mut self, event: &FileEvent) -> bool {
        let FileEvent::Activity {
            observed_at_ms,
            folder,
            kind,
            path,
            old_path,
            ..
        } = event
        else {
            return true;
        };
        self.seen.retain(|_, timestamp| {
            observed_at_ms.saturating_sub(*timestamp) <= DUPLICATE_WINDOW_MS
        });
        let key = DuplicateKey {
            folder: folder.clone(),
            kind: *kind,
            path: path.clone(),
            old_path: old_path.clone(),
        };
        if self
            .seen
            .get(&key)
            .is_some_and(|last| observed_at_ms.saturating_sub(*last) <= DUPLICATE_WINDOW_MS)
        {
            return false;
        }
        self.seen.insert(key, *observed_at_ms);
        true
    }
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
    use notify_debouncer_full::notify::event::{
        CreateKind, DataChange, ModifyKind, RemoveKind, RenameMode,
    };

    #[test]
    fn normalizes_create_modify_delete_and_rename() {
        let root = PathBuf::from(r"C:\watched");
        let file = root.join("a.txt");
        let moved = root.join("b.txt");
        let cases = [
            (
                Event::new(EventKind::Create(CreateKind::File)).add_path(file.clone()),
                FileActivityKind::Created,
            ),
            (
                Event::new(EventKind::Modify(ModifyKind::Data(DataChange::Any)))
                    .add_path(file.clone()),
                FileActivityKind::Modified,
            ),
            (
                Event::new(EventKind::Remove(RemoveKind::File)).add_path(file.clone()),
                FileActivityKind::Deleted,
            ),
            (
                Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
                    .add_path(file.clone())
                    .add_path(moved.clone()),
                FileActivityKind::Renamed,
            ),
        ];
        for (event, expected) in cases {
            let normalized = normalize_event(&root, &event, 100);
            assert!(
                matches!(normalized.as_slice(), [FileEvent::Activity { kind, .. }] if *kind == expected)
            );
        }
        let FileEvent::Activity { path, old_path, .. } = normalize_event(
            &root,
            &Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
                .add_path(file.clone())
                .add_path(moved.clone()),
            100,
        )
        .remove(0) else {
            panic!("rename event expected")
        };
        assert_eq!(path, moved);
        assert_eq!(old_path, Some(file));
    }

    #[test]
    fn duplicate_notifications_are_suppressed_but_later_changes_survive() {
        let mut normalizer = FileEventNormalizer::default();
        let make = |time| FileEvent::Activity {
            observed_at_ms: time,
            folder: PathBuf::from("folder"),
            kind: FileActivityKind::Modified,
            path: PathBuf::from("folder/file"),
            old_path: None,
            is_directory: None,
        };
        assert!(normalizer.accept(&make(1000)));
        assert!(!normalizer.accept(&make(1200)));
        assert!(normalizer.accept(&make(2000)));
    }

    #[test]
    fn refuses_disk_roots_and_overlapping_folder_watches() {
        let roots = [PathBuf::from(r"C:\Users\me")].into_iter().collect();
        assert!(validate_root(Path::new(r"C:\"), &HashSet::new()).is_err());
        assert!(validate_root(Path::new(r"C:\Users\me\Desktop"), &roots).is_err());
        assert!(validate_root(Path::new(r"C:\Temp"), &roots).is_ok());
    }

    #[tokio::test]
    async fn watches_only_the_selected_folder_and_publishes_file_events() {
        let root = std::env::temp_dir().join(format!(
            "afterimage-watch-{}-{}",
            std::process::id(),
            now_ms()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let (output_tx, mut output_rx) = mpsc::channel(32);
        let monitor = FileMonitor::new(output_tx).unwrap();
        let (command_tx, command_rx) = mpsc::channel(8);
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(monitor.run(command_rx, cancellation.clone()));
        command_tx
            .send(FileWatchCommand::Add(root.clone()))
            .await
            .unwrap();
        let status = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if matches!(
                    output_rx.recv().await,
                    Some(FileEvent::FolderStatus {
                        state: FileFolderState::Watching,
                        ..
                    })
                ) {
                    break;
                }
            }
        })
        .await
        .expect("folder should become watched");
        let _ = status;
        let file = root.join("created.txt");
        std::fs::write(&file, b"content is not inspected").unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(FileEvent::Activity {
                    kind: FileActivityKind::Created,
                    path,
                    ..
                }) = output_rx.recv().await
                {
                    if path == file {
                        break path;
                    }
                }
            }
        })
        .await
        .expect("create notification should arrive");
        assert_eq!(event, file);
        cancellation.cancel();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
