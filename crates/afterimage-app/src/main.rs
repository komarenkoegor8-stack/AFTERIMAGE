use afterimage_collectors::{
    file_activity::{FileMonitor, FileWatchCommand},
    network::NetworkCollector,
    ProcessCollector,
};
use afterimage_core::{
    AppSection, FileEvent, FileFolderState, ProcessEvent, ProcessIdentity, ProcessSnapshot,
    TcpConnection, TcpConnectionIdentity, TcpEvent, TcpState,
};
use afterimage_graph::{
    ForceLayout, GraphEdgeKind, GraphModel, GraphNodeId, GraphNodeKind, Vec2 as GraphVec2,
};
use afterimage_storage::{
    compare_sessions, reconstruct, EventStore, Observation, RecordedEvent, RecordedPayload,
    ReplaySnapshot, SessionComparison, SessionSummary,
};
use eframe::egui;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    sync::mpsc as std_mpsc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{runtime::Runtime, sync::mpsc};
use tokio_util::sync::CancellationToken;

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1180.0, 760.0])
            .with_min_inner_size([820.0, 520.0]),
        ..Default::default()
    };
    eframe::run_native(
        "AFTERIMAGE",
        options,
        Box::new(|_creation_context| Ok(Box::<AfterimageApp>::default())),
    )
}

struct AfterimageApp {
    active_section: AppSection,
    runtime: Runtime,
    cancellation: CancellationToken,
    process_cancellation: CancellationToken,
    network_cancellation: CancellationToken,
    process_sender: mpsc::Sender<ProcessEvent>,
    network_sender: mpsc::Sender<TcpEvent>,
    process_running: bool,
    network_running: bool,
    event_rx: std_mpsc::Receiver<UiEvent>,
    processes: HashMap<ProcessIdentity, ProcessSnapshot>,
    selected: Option<ProcessIdentity>,
    search: String,
    last_event: String,
    connections: HashMap<TcpConnectionIdentity, TcpConnection>,
    selected_connection: Option<TcpConnectionIdentity>,
    network_search: String,
    network_status: String,
    graph: GraphModel,
    graph_layout: ForceLayout,
    graph_dirty: bool,
    selected_graph_node: Option<GraphNodeId>,
    dragged_graph_node: Option<GraphNodeId>,
    graph_search: String,
    show_process_nodes: bool,
    show_application_nodes: bool,
    show_endpoint_nodes: bool,
    show_hierarchy_edges: bool,
    show_tcp_edges: bool,
    graph_zoom: f32,
    graph_pan: egui::Vec2,
    event_store: Option<EventStore>,
    storage_status: String,
    sessions: Vec<SessionSummary>,
    active_session_id: Option<i64>,
    selected_session_id: Option<i64>,
    session_name: String,
    recorded_events: Vec<RecordedEvent>,
    pending_events: Vec<RecordedPayload>,
    last_store_flush: Instant,
    event_search: String,
    export_path: String,
    playback_cursor_ms: u64,
    playback_speed: f32,
    playback_playing: bool,
    playback_last_tick: Instant,
    replay: ReplaySnapshot,
    replay_graph: GraphModel,
    replay_layout: ForceLayout,
    file_events: Vec<FileEvent>,
    watched_folders: Vec<PathBuf>,
    file_commands: Option<mpsc::Sender<FileWatchCommand>>,
    file_status: String,
    file_search: String,
    simplified_map: bool,
    show_graph_labels: bool,
    light_theme: bool,
    settings_path: Option<PathBuf>,
    comparison_a: Option<i64>,
    comparison_b: Option<i64>,
    comparison: Option<SessionComparison>,
    comparison_status: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct AppSettings {
    light_theme: bool,
    simplified_map: bool,
    show_graph_labels: bool,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            light_theme: false,
            simplified_map: true,
            show_graph_labels: true,
        }
    }
}

enum UiEvent {
    Process(ProcessEvent),
    Network(TcpEvent),
    File(FileEvent),
}

impl Default for AfterimageApp {
    fn default() -> Self {
        let runtime = Runtime::new().expect("create async process collection runtime");
        let settings_path = default_settings_path();
        let settings: AppSettings = settings_path
            .as_ref()
            .and_then(|path| fs::read(path).ok())
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default();
        let (event_store, storage_status, sessions) = match default_store() {
            Ok(store) => match store.sessions() {
                Ok(sessions) => (
                    Some(store),
                    "Recording database ready".to_string(),
                    sessions,
                ),
                Err(error) => (
                    Some(store),
                    format!("Database read failed: {error}"),
                    Vec::new(),
                ),
            },
            Err(error) => (None, format!("Recording unavailable: {error}"), Vec::new()),
        };
        let cancellation = CancellationToken::new();
        let (process_tx, mut process_rx) = mpsc::channel(2048);
        let (network_tx, mut network_rx) = mpsc::channel(2048);
        let (file_tx, mut file_rx) = mpsc::channel(2048);
        let (file_command_tx, file_command_rx) = mpsc::channel(32);
        let (ui_tx, ui_rx) = std_mpsc::channel();
        let process_sender = process_tx.clone();
        let process_cancellation = cancellation.child_token();
        let process_child = process_cancellation.clone();
        let (last_event, process_running) = match ProcessCollector::new(Duration::from_secs(1)) {
            Ok(collector) => {
                runtime.spawn(async move {
                    let _ = collector.run(process_tx, process_child).await;
                });
                ("Starting process discovery…".into(), true)
            }
            Err(error) => (format!("Process discovery unavailable: {error}"), false),
        };
        let network_sender = network_tx.clone();
        let network_cancellation = cancellation.child_token();
        let network_child = network_cancellation.clone();
        runtime.spawn(async move {
            let _ = NetworkCollector::new(Duration::from_secs(1))
                .run(network_tx, network_child)
                .await;
        });
        let file_child = cancellation.clone();
        let file_status = match FileMonitor::new(file_tx) {
            Ok(monitor) => {
                runtime.spawn(async move {
                    let _ = monitor.run(file_command_rx, file_child).await;
                });
                "Choose folders to monitor".to_string()
            }
            Err(error) => format!("File watcher unavailable: {error}"),
        };
        let file_ui_tx = ui_tx.clone();
        runtime.spawn(async move {
            while let Some(event) = file_rx.recv().await {
                if file_ui_tx.send(UiEvent::File(event)).is_err() {
                    break;
                }
            }
        });
        let process_ui_tx = ui_tx.clone();
        runtime.spawn(async move {
            while let Some(event) = process_rx.recv().await {
                if process_ui_tx.send(UiEvent::Process(event)).is_err() {
                    break;
                }
            }
        });
        runtime.spawn(async move {
            while let Some(event) = network_rx.recv().await {
                if ui_tx.send(UiEvent::Network(event)).is_err() {
                    break;
                }
            }
        });
        Self {
            active_section: AppSection::Home,
            runtime,
            cancellation,
            process_cancellation,
            network_cancellation,
            process_sender,
            network_sender,
            process_running,
            network_running: true,
            event_rx: ui_rx,
            processes: HashMap::new(),
            selected: None,
            search: String::new(),
            last_event,
            connections: HashMap::new(),
            selected_connection: None,
            network_search: String::new(),
            network_status: "Starting IPv4/IPv6 TCP table collection…".into(),
            graph: GraphModel::default(),
            graph_layout: ForceLayout::default(),
            graph_dirty: true,
            selected_graph_node: None,
            dragged_graph_node: None,
            graph_search: String::new(),
            show_process_nodes: true,
            show_application_nodes: true,
            show_endpoint_nodes: true,
            show_hierarchy_edges: true,
            show_tcp_edges: true,
            graph_zoom: 1.0,
            graph_pan: egui::Vec2::ZERO,
            event_store,
            storage_status,
            sessions,
            active_session_id: None,
            selected_session_id: None,
            session_name: String::new(),
            recorded_events: Vec::new(),
            pending_events: Vec::new(),
            last_store_flush: Instant::now(),
            event_search: String::new(),
            export_path: "afterimage-session.json".into(),
            playback_cursor_ms: 0,
            playback_speed: 1.0,
            playback_playing: false,
            playback_last_tick: Instant::now(),
            replay: ReplaySnapshot::default(),
            replay_graph: GraphModel::default(),
            replay_layout: ForceLayout::default(),
            file_events: Vec::new(),
            watched_folders: Vec::new(),
            file_commands: Some(file_command_tx),
            file_status,
            file_search: String::new(),
            simplified_map: settings.simplified_map,
            show_graph_labels: settings.show_graph_labels,
            light_theme: settings.light_theme,
            settings_path,
            comparison_a: None,
            comparison_b: None,
            comparison: None,
            comparison_status: String::new(),
        }
    }
}

impl Drop for AfterimageApp {
    fn drop(&mut self) {
        let _ = self.flush_pending(true);
        self.cancellation.cancel();
        self.process_cancellation.cancel();
        self.network_cancellation.cancel();
    }
}

impl AfterimageApp {
    fn save_settings(&self) {
        let Some(path) = self.settings_path.as_ref() else {
            return;
        };
        let settings = AppSettings {
            light_theme: self.light_theme,
            simplified_map: self.simplified_map,
            show_graph_labels: self.show_graph_labels,
        };
        if let Ok(bytes) = serde_json::to_vec_pretty(&settings) {
            if let Some(parent) = path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            let _ = fs::write(path, bytes);
        }
    }

    fn start_process_collector(&mut self) {
        if self.process_running {
            return;
        }
        match ProcessCollector::new(Duration::from_secs(1)) {
            Ok(collector) => {
                self.process_cancellation = self.cancellation.child_token();
                let token = self.process_cancellation.clone();
                let sender = self.process_sender.clone();
                self.runtime.spawn(async move {
                    let _ = collector.run(sender, token).await;
                });
                self.process_running = true;
                self.last_event = "Process discovery started".into();
            }
            Err(error) => self.last_event = format!("Process discovery unavailable: {error}"),
        }
    }

    fn stop_process_collector(&mut self) {
        self.process_cancellation.cancel();
        self.process_running = false;
        self.last_event = "Process discovery stopped".into();
    }

    fn start_network_collector(&mut self) {
        if self.network_running {
            return;
        }
        self.network_cancellation = self.cancellation.child_token();
        let token = self.network_cancellation.clone();
        let sender = self.network_sender.clone();
        self.runtime.spawn(async move {
            let _ = NetworkCollector::new(Duration::from_secs(1))
                .run(sender, token)
                .await;
        });
        self.network_running = true;
        self.network_status = "Starting IPv4/IPv6 TCP table collection…".into();
    }

    fn stop_network_collector(&mut self) {
        self.network_cancellation.cancel();
        self.network_running = false;
        self.network_status = "TCP collection stopped".into();
    }

    fn drain_events(&mut self) {
        while let Ok(event) = self.event_rx.try_recv() {
            match event {
                UiEvent::Process(event) => {
                    self.persist_collector_event(RecordedPayload::Process(event.clone()));
                    match event {
                        ProcessEvent::Started { process, .. }
                        | ProcessEvent::Updated { process, .. } => {
                            self.last_event =
                                format!("Process: {} (PID {})", process.name, process.identity.pid);
                            self.processes.insert(process.identity, process);
                            self.graph_dirty = true;
                        }
                        ProcessEvent::Exited { process, .. } => {
                            self.processes.remove(&process.identity);
                            self.graph_dirty = true;
                            self.last_event =
                                format!("Exited: {} (PID {})", process.name, process.identity.pid);
                        }
                    }
                }
                UiEvent::Network(event) => {
                    self.persist_collector_event(RecordedPayload::Tcp(event.clone()));
                    match event {
                        TcpEvent::Opened { connection, .. }
                        | TcpEvent::Updated { connection, .. } => {
                            self.connections
                                .insert(connection.identity.clone(), connection);
                            self.graph_dirty = true;
                        }
                        TcpEvent::Closed { connection, .. } => {
                            self.connections.remove(&connection.identity);
                            self.graph_dirty = true;
                        }
                        TcpEvent::CollectionStatus { warnings, .. } => {
                            self.network_status = if warnings.is_empty() {
                                "IPv4 and IPv6 TCP tables live".into()
                            } else {
                                warnings.join(" · ")
                            };
                        }
                    }
                }
                UiEvent::File(event) => {
                    self.persist_collector_event(RecordedPayload::File(event.clone()));
                    match &event {
                        FileEvent::Activity { .. } => {
                            self.file_events.push(event.clone());
                            if self.file_events.len() > 5000 {
                                self.file_events.remove(0);
                            }
                            self.graph_dirty = true;
                        }
                        FileEvent::FolderStatus {
                            folder,
                            state,
                            message,
                            ..
                        } => {
                            match state {
                                FileFolderState::Watching => {
                                    if !self.watched_folders.contains(folder) {
                                        self.watched_folders.push(folder.clone());
                                    }
                                }
                                FileFolderState::Stopped | FileFolderState::Error => {
                                    self.watched_folders.retain(|known| known != folder)
                                }
                            }
                            self.file_status = message
                                .clone()
                                .unwrap_or_else(|| format!("{:?}: {}", state, folder.display()));
                            self.graph_dirty = true;
                        }
                        FileEvent::Warning { message, .. } => self.file_status = message.clone(),
                    }
                    if let FileEvent::Activity { kind, path, .. } = event {
                        self.last_event = format!("File {kind:?}: {}", path.display());
                    }
                }
            }
        }
        if self
            .selected
            .is_some_and(|identity| !self.processes.contains_key(&identity))
        {
            self.selected = None;
        }
        if self
            .selected_connection
            .as_ref()
            .is_some_and(|identity| !self.connections.contains_key(identity))
        {
            self.selected_connection = None;
        }
    }

    fn persist_collector_event(&mut self, payload: RecordedPayload) {
        if self.active_session_id.is_none() {
            return;
        }
        self.pending_events.push(payload);
        if self.pending_events.len() >= 128 {
            let _ = self.flush_pending(true);
        }
    }

    fn flush_pending(&mut self, force: bool) -> bool {
        let Some(session_id) = self.active_session_id else {
            return self.pending_events.is_empty();
        };
        if self.pending_events.is_empty() {
            return true;
        }
        if !force
            && self.pending_events.len() < 128
            && self.last_store_flush.elapsed() < Duration::from_millis(250)
        {
            return true;
        }
        let Some(store) = self.event_store.as_mut() else {
            return false;
        };
        match store.record_batch(session_id, &self.pending_events) {
            Ok(mut events) => {
                self.pending_events.clear();
                self.recorded_events.append(&mut events);
                const LIVE_CACHE_LIMIT: usize = 5000;
                if self.recorded_events.len() > LIVE_CACHE_LIMIT {
                    let excess = self.recorded_events.len() - LIVE_CACHE_LIMIT;
                    self.recorded_events.drain(0..excess);
                }
                self.last_store_flush = Instant::now();
                self.storage_status = format!("Recording session {session_id}");
                true
            }
            Err(error) => {
                self.storage_status = format!("Recording write failed: {error}");
                false
            }
        }
    }

    fn refresh_sessions(&mut self) {
        if let Some(store) = self.event_store.as_ref() {
            match store.sessions() {
                Ok(sessions) => self.sessions = sessions,
                Err(error) => self.storage_status = format!("Session list failed: {error}"),
            }
        }
    }

    fn load_session(&mut self, session_id: i64) {
        self.playback_playing = false;
        self.selected_session_id = Some(session_id);
        self.export_path = format!("afterimage-session-{session_id}.json");
        if let Some(store) = self.event_store.as_ref() {
            match store.events(session_id) {
                Ok(events) => {
                    self.recorded_events = events;
                    let session_start = store
                        .session(session_id)
                        .ok()
                        .flatten()
                        .map(|session| session.started_at_ms)
                        .unwrap_or(0);
                    self.playback_cursor_ms = self
                        .recorded_events
                        .first()
                        .map_or(session_start, |event| event.observed_at_ms);
                    self.reconstruct_replay();
                    self.storage_status = format!(
                        "Loaded session {session_id} · {} events",
                        self.recorded_events.len()
                    );
                }
                Err(error) => self.storage_status = format!("Session load failed: {error}"),
            }
        }
    }

    fn start_recording(&mut self) {
        let Some(store) = self.event_store.as_mut() else {
            self.storage_status = "Recording database is unavailable".into();
            return;
        };
        let started_at_ms = current_time_ms();
        let name = if self.session_name.trim().is_empty() {
            format!("AFTERIMAGE session {started_at_ms}")
        } else {
            self.session_name.trim().to_string()
        };
        match store.create_session(&name, started_at_ms) {
            Ok(session_id) => {
                self.active_session_id = Some(session_id);
                self.selected_session_id = Some(session_id);
                self.recorded_events.clear();
                self.pending_events.clear();
                self.last_store_flush = Instant::now();
                self.playback_cursor_ms = started_at_ms;
                self.storage_status = format!("Recording session {session_id}");
                self.refresh_sessions();
            }
            Err(error) => self.storage_status = format!("Could not start recording: {error}"),
        }
    }

    fn stop_recording(&mut self) {
        if !self.flush_pending(true) {
            return;
        }
        let Some(session_id) = self.active_session_id else {
            return;
        };
        let result = self
            .event_store
            .as_mut()
            .map(|store| store.stop_session(session_id, current_time_ms()));
        match result {
            Some(Ok(())) => {
                self.active_session_id = None;
                self.storage_status = format!("Recording stopped · session {session_id}");
                self.refresh_sessions();
                self.load_session(session_id);
            }
            Some(Err(error)) => self.storage_status = format!("Could not stop recording: {error}"),
            None => self.storage_status = "Recording database is unavailable".into(),
        }
    }

    fn reconstruct_replay(&mut self) {
        match reconstruct(&self.recorded_events, self.playback_cursor_ms) {
            Ok(snapshot) => {
                self.replay = snapshot;
                self.replay_graph.rebuild_with_files(
                    &self.replay.processes,
                    &self.replay.connections,
                    &self.replay.file_events,
                    &[],
                );
            }
            Err(error) => self.storage_status = format!("Replay failed: {error}"),
        }
    }

    fn advance_playback(&mut self) {
        let now = Instant::now();
        if !self.playback_playing {
            self.playback_last_tick = now;
            return;
        }
        let elapsed = now.duration_since(self.playback_last_tick).as_secs_f64();
        self.playback_last_tick = now;
        let end = self.timeline_bounds().1;
        let advance = (elapsed * 1000.0 * f64::from(self.playback_speed)).max(0.0) as u64;
        let next = self.playback_cursor_ms.saturating_add(advance).min(end);
        if next != self.playback_cursor_ms {
            self.playback_cursor_ms = next;
            self.reconstruct_replay();
        }
        if self.playback_cursor_ms >= end {
            self.playback_playing = false;
        }
    }

    fn timeline_bounds(&self) -> (u64, u64) {
        let session = self
            .selected_session_id
            .and_then(|id| self.sessions.iter().find(|session| session.id == id));
        let start = session
            .map(|session| session.started_at_ms)
            .or_else(|| {
                self.recorded_events
                    .first()
                    .map(|event| event.observed_at_ms)
            })
            .unwrap_or(0);
        let latest_event = self
            .recorded_events
            .iter()
            .map(|event| event.observed_at_ms)
            .max()
            .unwrap_or(start);
        let end = session
            .and_then(|session| session.ended_at_ms)
            .unwrap_or_else(current_time_ms)
            .max(latest_event)
            .max(start.saturating_add(1));
        (start, end)
    }

    fn export_selected_session(&mut self) {
        let Some(session_id) = self.selected_session_id else {
            self.storage_status = "Select a session to export".into();
            return;
        };
        if !self.flush_pending(true) {
            return;
        }
        let Some(store) = self.event_store.as_ref() else {
            return;
        };
        match store.export_session(session_id, PathBuf::from(self.export_path.trim())) {
            Ok(path) => self.storage_status = format!("Exported session to {}", path.display()),
            Err(error) => self.storage_status = format!("Session export failed: {error}"),
        }
    }

    fn timeline_explorer(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("Timeline & Replay");
            ui.separator();
            ui.weak(&self.storage_status);
        });
        ui.add_space(6.0);
        ui.horizontal(|ui| {
            ui.label("Session name");
            ui.add_enabled(
                self.active_session_id.is_none(),
                egui::TextEdit::singleline(&mut self.session_name).desired_width(220.0),
            );
            if self.active_session_id.is_some() {
                if ui.button("Stop recording").clicked() {
                    self.stop_recording();
                }
            } else if ui.button("Start recording").clicked() {
                self.start_recording();
            }
            ui.separator();
            let mut selected = self.selected_session_id;
            ui.add_enabled_ui(self.active_session_id.is_none(), |ui| {
                egui::ComboBox::from_id_salt("recording_sessions")
                    .selected_text(
                        selected
                            .and_then(|id| {
                                self.sessions
                                    .iter()
                                    .find(|session| session.id == id)
                                    .map(|session| session.name.as_str())
                            })
                            .unwrap_or("Select session"),
                    )
                    .show_ui(ui, |ui| {
                        for session in &self.sessions {
                            ui.selectable_value(
                                &mut selected,
                                Some(session.id),
                                format!("{} · #{}", session.name, session.id),
                            );
                        }
                    });
            });
            if selected != self.selected_session_id {
                if let Some(session_id) = selected {
                    self.load_session(session_id);
                }
            }
        });
        ui.horizontal(|ui| {
            ui.label("Export JSON");
            ui.text_edit_singleline(&mut self.export_path);
            if ui.button("Export session").clicked() {
                self.export_selected_session();
            }
        });

        let (start, end) = self.timeline_bounds();
        ui.horizontal(|ui| {
            let was_playing = self.playback_playing;
            if ui
                .add_enabled(
                    self.active_session_id.is_none() && self.selected_session_id.is_some(),
                    egui::Button::new(if was_playing { "Pause" } else { "Play" }),
                )
                .clicked()
            {
                if !self.playback_playing && self.playback_cursor_ms >= end {
                    self.playback_cursor_ms = start;
                    self.reconstruct_replay();
                }
                self.playback_playing = !self.playback_playing;
                self.playback_last_tick = Instant::now();
            }
            if ui
                .add_enabled(
                    self.active_session_id.is_none() && self.selected_session_id.is_some(),
                    egui::Button::new("−5s"),
                )
                .clicked()
            {
                self.playback_cursor_ms = self.playback_cursor_ms.saturating_sub(5000).max(start);
                self.reconstruct_replay();
            }
            if ui
                .add_enabled(
                    self.active_session_id.is_none() && self.selected_session_id.is_some(),
                    egui::Button::new("+5s"),
                )
                .clicked()
            {
                self.playback_cursor_ms = self.playback_cursor_ms.saturating_add(5000).min(end);
                self.reconstruct_replay();
            }
            ui.add(
                egui::Slider::new(&mut self.playback_speed, 0.25..=4.0)
                    .text("Speed")
                    .step_by(0.25),
            );
            ui.label(format!(
                "{} / {}",
                format_timestamp(self.playback_cursor_ms),
                format_timestamp(end)
            ));
        });
        let mut cursor_seconds = self.playback_cursor_ms as f64 / 1000.0;
        let start_seconds = start as f64 / 1000.0;
        let end_seconds = end as f64 / 1000.0;
        if ui
            .add_enabled(
                self.active_session_id.is_none() && self.selected_session_id.is_some(),
                egui::Slider::new(&mut cursor_seconds, start_seconds..=end_seconds)
                    .text("Seek")
                    .step_by(0.1),
            )
            .changed()
        {
            self.playback_cursor_ms = (cursor_seconds * 1000.0).round().max(0.0) as u64;
            self.playback_playing = false;
            self.reconstruct_replay();
        }
        self.draw_timeline_track(ui, start, end);

        if self.active_session_id.is_some() {
            ui.weak("Stop recording to seek and replay the complete session. The live timeline keeps a recent event window while recording.");
        }
        ui.columns(2, |columns| {
            columns[0].horizontal(|ui| {
                ui.label("Historical event search");
                ui.text_edit_singleline(&mut self.event_search);
            });
            let query = self.event_search.trim().to_lowercase();
            let mut matches: Vec<_> = self
                .recorded_events
                .iter()
                .filter(|event| {
                    query.is_empty()
                        || format!(
                            "{} {} {} {}",
                            event.source, event.kind, event.entity_key, event.payload_json
                        )
                        .to_lowercase()
                        .contains(&query)
                })
                .cloned()
                .collect();
            matches.sort_by(|a, b| {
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
            columns[0].label(format!("{} matching event(s)", matches.len()));
            egui::ScrollArea::vertical()
                .max_height(280.0)
                .show(&mut columns[0], |ui| {
                    for event in matches.into_iter().rev().take(250) {
                        if ui
                            .add_enabled(
                                self.active_session_id.is_none()
                                    && self.selected_session_id.is_some(),
                                egui::Button::new(format!(
                                    "{} · {} {} · {}",
                                    format_timestamp(event.observed_at_ms),
                                    event.source,
                                    event.kind,
                                    event.entity_key
                                )),
                            )
                            .clicked()
                        {
                            self.playback_cursor_ms = event.observed_at_ms;
                            self.playback_playing = false;
                            self.reconstruct_replay();
                        }
                    }
                });
            columns[1].horizontal(|ui| {
                ui.strong("Reconstructed graph");
                ui.label(format!(
                    "{} processes · {} TCP endpoints",
                    self.replay.processes.len(),
                    self.replay.connections.len()
                ));
            });
            self.replay_map(&mut columns[1]);
        });
    }

    fn draw_timeline_track(&mut self, ui: &mut egui::Ui, start: u64, end: u64) {
        let width = ui.available_width();
        let sense = if self.active_session_id.is_none() {
            egui::Sense::click()
        } else {
            egui::Sense::hover()
        };
        let (rect, response) = ui.allocate_exact_size(egui::vec2(width, 34.0), sense);
        let painter = ui.painter_at(rect);
        painter.rect_filled(rect, 4.0, egui::Color32::from_rgb(27, 33, 44));
        let duration = (end.saturating_sub(start)).max(1) as f32;
        let x_for = |time: u64| {
            rect.left()
                + ((time.saturating_sub(start) as f32 / duration).clamp(0.0, 1.0) * rect.width())
        };
        for event in &self.recorded_events {
            let color = if event.source == "process" {
                egui::Color32::from_rgb(98, 158, 234)
            } else {
                egui::Color32::from_rgb(235, 151, 77)
            };
            let x = x_for(event.observed_at_ms);
            painter.line_segment(
                [
                    egui::pos2(x, rect.top() + 5.0),
                    egui::pos2(x, rect.bottom() - 5.0),
                ],
                egui::Stroke::new(1.0_f32, color),
            );
        }
        let cursor_x = x_for(self.playback_cursor_ms);
        painter.line_segment(
            [
                egui::pos2(cursor_x, rect.top()),
                egui::pos2(cursor_x, rect.bottom()),
            ],
            egui::Stroke::new(2.0_f32, egui::Color32::WHITE),
        );
        if self.active_session_id.is_none() && response.clicked() {
            if let Some(pointer) = response.interact_pointer_pos() {
                self.playback_cursor_ms = start
                    .saturating_add(
                        ((pointer.x - rect.left()) / rect.width().max(1.0) * duration) as u64,
                    )
                    .min(end);
                self.playback_playing = false;
                self.reconstruct_replay();
            }
        }
    }

    fn replay_map(&mut self, ui: &mut egui::Ui) {
        let (rect, _) = ui.allocate_exact_size(
            egui::vec2(ui.available_width(), 320.0),
            egui::Sense::hover(),
        );
        let painter = ui.painter_at(rect);
        painter.rect_filled(rect, 6.0, egui::Color32::from_rgb(14, 18, 26));
        self.replay_layout
            .step(&mut self.replay_graph, ui.input(|input| input.stable_dt));
        if self.replay_graph.nodes.is_empty() {
            painter.text(
                rect.center(),
                egui::Align2::CENTER_CENTER,
                "No graph state at this time",
                egui::FontId::proportional(14.0),
                egui::Color32::LIGHT_GRAY,
            );
            return;
        }
        let extent = self
            .replay_graph
            .nodes
            .values()
            .map(|node| node.position.x.abs().max(node.position.y.abs()))
            .fold(100.0_f32, f32::max);
        let scale = ((rect.width().min(rect.height()) * 0.42) / extent).clamp(0.16, 1.1);
        for edge in &self.replay_graph.edges {
            let (Some(from), Some(to)) = (
                self.replay_graph.nodes.get(&edge.from),
                self.replay_graph.nodes.get(&edge.to),
            ) else {
                continue;
            };
            let a = rect.center() + egui::vec2(from.position.x, from.position.y) * scale;
            let b = rect.center() + egui::vec2(to.position.x, to.position.y) * scale;
            painter.line_segment(
                [a, b],
                egui::Stroke::new(1.0_f32, egui::Color32::from_gray(88)),
            );
        }
        for node in self.replay_graph.nodes.values() {
            let position = rect.center() + egui::vec2(node.position.x, node.position.y) * scale;
            let color = match node.kind {
                GraphNodeKind::Process => egui::Color32::from_rgb(98, 158, 234),
                GraphNodeKind::Application => egui::Color32::from_rgb(161, 133, 225),
                GraphNodeKind::Endpoint => egui::Color32::from_rgb(67, 190, 169),
                GraphNodeKind::Folder => egui::Color32::from_rgb(208, 164, 83),
                GraphNodeKind::File => egui::Color32::from_rgb(199, 115, 129),
                GraphNodeKind::Host => egui::Color32::from_rgb(224, 139, 86),
            };
            painter.circle_filled(position, 4.5, color);
            if scale > 0.5 {
                painter.text(
                    position + egui::vec2(0.0, 6.0),
                    egui::Align2::CENTER_TOP,
                    &node.label,
                    egui::FontId::proportional(9.0),
                    color,
                );
            }
        }
    }

    fn live_map(&mut self, ui: &mut egui::Ui) {
        if self.graph_dirty {
            if self.simplified_map {
                self.graph.rebuild_simplified(
                    &self.processes,
                    &self.connections,
                    &self.file_events,
                    &self.watched_folders,
                );
            } else {
                self.graph.rebuild_with_files(
                    &self.processes,
                    &self.connections,
                    &self.file_events,
                    &self.watched_folders,
                );
            }
            self.graph_dirty = false;
        }
        let dt = ui.input(|input| input.stable_dt).clamp(0.001, 0.04);
        self.graph_layout.step(&mut self.graph, dt);
        ui.horizontal(|ui| {
            ui.heading(if self.active_section == AppSection::Graph {
                "Graph"
            } else {
                "Live Map"
            });
            ui.separator();
            if ui
                .selectable_label(self.simplified_map, "Overview")
                .clicked()
            {
                if !self.simplified_map {
                    self.simplified_map = true;
                    self.graph_dirty = true;
                    self.selected_graph_node = None;
                    self.save_settings();
                }
            }
            if ui
                .selectable_label(!self.simplified_map, "Full detail")
                .clicked()
            {
                if self.simplified_map {
                    self.simplified_map = false;
                    self.graph_dirty = true;
                    self.selected_graph_node = None;
                    self.save_settings();
                }
            }
            ui.separator();
            ui.label(format!(
                "{} nodes · {} relationships",
                self.graph.nodes.len(),
                self.graph.edges.len()
            ));
            ui.separator();
            ui.label("Search");
            ui.text_edit_singleline(&mut self.graph_search);
            if ui.button("Reset view").clicked() {
                self.graph_zoom = 1.0;
                self.graph_pan = egui::Vec2::ZERO;
            }
        });
        ui.horizontal(|ui| {
            if self.simplified_map {
                ui.weak("Grouped applications and remote hosts · process instances and ports are summarized");
            } else {
                ui.checkbox(&mut self.show_process_nodes, "Processes");
                ui.checkbox(&mut self.show_application_nodes, "Applications");
                ui.checkbox(&mut self.show_endpoint_nodes, "Endpoints");
                ui.separator();
                ui.checkbox(&mut self.show_hierarchy_edges, "Hierarchy");
                ui.checkbox(&mut self.show_tcp_edges, "TCP");
            }
            ui.separator();
            ui.label(format!("Zoom {:.0}%", self.graph_zoom * 100.0));
        });
        ui.add_space(4.0);

        let available = ui.available_size();
        let details_width = 250.0_f32.min((available.x * 0.32).max(190.0));
        let map_width = (available.x - details_width - 8.0).max(180.0);
        ui.horizontal(|ui| {
            ui.allocate_ui_with_layout(
                egui::vec2(map_width, available.y),
                egui::Layout::top_down(egui::Align::Min),
                |map_ui| {
                    let size = map_ui.available_size();
                    let (rect, response) =
                        map_ui.allocate_exact_size(size, egui::Sense::click_and_drag());
                    let painter = map_ui.painter_at(rect);
                    painter.rect_filled(rect, 6.0, egui::Color32::from_rgb(14, 18, 26));

                    let query = self.graph_search.trim().to_lowercase();
                    let visible_ids: Vec<_> = self
                        .graph
                        .nodes
                        .iter()
                        .filter_map(|(id, node)| {
                            let kind_enabled = match node.kind {
                                GraphNodeKind::Process => self.show_process_nodes,
                                GraphNodeKind::Application => self.show_application_nodes,
                                GraphNodeKind::Endpoint => self.show_endpoint_nodes,
                                GraphNodeKind::Folder | GraphNodeKind::File => true,
                                GraphNodeKind::Host => true,
                            };
                            let matches_search = query.is_empty()
                                || node.label.to_lowercase().contains(&query)
                                || node.details.to_lowercase().contains(&query);
                            (kind_enabled && matches_search).then_some(id.clone())
                        })
                        .collect();
                    let visible_set: std::collections::HashSet<_> =
                        visible_ids.iter().cloned().collect();

                    if response.hovered() {
                        let scroll = map_ui.input(|input| input.smooth_scroll_delta.y);
                        if scroll != 0.0 {
                            let old_zoom = self.graph_zoom;
                            self.graph_zoom =
                                (self.graph_zoom * (scroll * 0.0015).exp()).clamp(0.18, 3.2);
                            if let Some(pointer) = response.hover_pos() {
                                let world = egui::vec2(
                                    (pointer.x - rect.center().x - self.graph_pan.x) / old_zoom,
                                    (pointer.y - rect.center().y - self.graph_pan.y) / old_zoom,
                                );
                                self.graph_pan += egui::vec2(
                                    pointer.x - rect.center().x - self.graph_pan.x,
                                    pointer.y - rect.center().y - self.graph_pan.y,
                                ) - world * self.graph_zoom;
                            }
                        }
                    }
                    if response.drag_started() {
                        if let Some(pointer) = response.interact_pointer_pos() {
                            let nearest = visible_ids
                                .iter()
                                .filter_map(|id| {
                                    self.graph.nodes.get(id).map(|node| {
                                        (
                                            id,
                                            node,
                                            screen_position(
                                                rect,
                                                self.graph_pan,
                                                self.graph_zoom,
                                                node.position,
                                            ),
                                        )
                                    })
                                })
                                .map(|(id, node, position)| (id, node, position.distance(pointer)))
                                .filter(|(_, node, distance)| {
                                    *distance <= node_radius(node.kind, self.graph_zoom) + 6.0
                                })
                                .min_by(|a, b| a.2.total_cmp(&b.2))
                                .map(|(id, _, _)| id.clone());
                            self.dragged_graph_node = nearest;
                            if let Some(id) = &self.dragged_graph_node {
                                self.graph.set_pinned(id, true);
                            }
                        }
                    }
                    if response.dragged() {
                        if let Some(pointer) = response.interact_pointer_pos() {
                            if let Some(id) = self.dragged_graph_node.clone() {
                                let world = GraphVec2::new(
                                    (pointer.x - rect.center().x - self.graph_pan.x)
                                        / self.graph_zoom,
                                    (pointer.y - rect.center().y - self.graph_pan.y)
                                        / self.graph_zoom,
                                );
                                self.graph.set_position(&id, world);
                            } else {
                                self.graph_pan += response.drag_delta();
                            }
                        }
                    }
                    if response.drag_stopped() {
                        if let Some(id) = self.dragged_graph_node.take() {
                            self.graph.set_pinned(&id, false);
                        }
                    }
                    if response.clicked() {
                        if let Some(pointer) = response.interact_pointer_pos() {
                            self.selected_graph_node = visible_ids
                                .iter()
                                .filter_map(|id| {
                                    self.graph.nodes.get(id).map(|node| {
                                        (
                                            id,
                                            node,
                                            screen_position(
                                                rect,
                                                self.graph_pan,
                                                self.graph_zoom,
                                                node.position,
                                            ),
                                        )
                                    })
                                })
                                .map(|(id, node, position)| (id, node, position.distance(pointer)))
                                .filter(|(_, node, distance)| {
                                    *distance <= node_radius(node.kind, self.graph_zoom) + 5.0
                                })
                                .min_by(|a, b| a.2.total_cmp(&b.2))
                                .map(|(id, _, _)| id.clone());
                        }
                    }

                    let selected = self.selected_graph_node.as_ref();
                    for edge in &self.graph.edges {
                        if !visible_set.contains(&edge.from) || !visible_set.contains(&edge.to) {
                            continue;
                        }
                        let show_edge = match edge.kind {
                            GraphEdgeKind::ParentChild
                            | GraphEdgeKind::Runs
                            | GraphEdgeKind::OwnsEndpoint => self.show_hierarchy_edges,
                            GraphEdgeKind::ObservedTcp(_) => self.show_tcp_edges,
                            GraphEdgeKind::Contains => true,
                            GraphEdgeKind::ConnectsTo => true,
                        };
                        if !show_edge {
                            continue;
                        }
                        let (Some(from), Some(to)) = (
                            self.graph.nodes.get(&edge.from),
                            self.graph.nodes.get(&edge.to),
                        ) else {
                            continue;
                        };
                        let a =
                            screen_position(rect, self.graph_pan, self.graph_zoom, from.position);
                        let b = screen_position(rect, self.graph_pan, self.graph_zoom, to.position);
                        let color = match edge.kind {
                            GraphEdgeKind::ParentChild => egui::Color32::from_rgb(112, 132, 165),
                            GraphEdgeKind::Runs => egui::Color32::from_rgb(116, 139, 202),
                            GraphEdgeKind::OwnsEndpoint => egui::Color32::from_rgb(71, 165, 157),
                            GraphEdgeKind::Contains => egui::Color32::from_rgb(208, 164, 83),
                            GraphEdgeKind::ConnectsTo => egui::Color32::from_rgb(98, 177, 174),
                            GraphEdgeKind::ObservedTcp(TcpState::Established) => {
                                egui::Color32::from_rgb(235, 151, 77)
                            }
                            GraphEdgeKind::ObservedTcp(_) => egui::Color32::from_rgb(185, 125, 72),
                        };
                        let highlighted =
                            selected.is_some_and(|id| id == &edge.from || id == &edge.to);
                        painter.line_segment(
                            [a, b],
                            egui::Stroke::new(
                                if highlighted { 2.2_f32 } else { 1.0_f32 },
                                if highlighted {
                                    color
                                } else {
                                    color.gamma_multiply(0.62)
                                },
                            ),
                        );
                    }
                    for id in &visible_ids {
                        let Some(node) = self.graph.nodes.get(id) else {
                            continue;
                        };
                        let position =
                            screen_position(rect, self.graph_pan, self.graph_zoom, node.position);
                        let radius = node_radius(node.kind, self.graph_zoom);
                        let color = match node.kind {
                            GraphNodeKind::Process => egui::Color32::from_rgb(98, 158, 234),
                            GraphNodeKind::Application => egui::Color32::from_rgb(161, 133, 225),
                            GraphNodeKind::Endpoint => egui::Color32::from_rgb(67, 190, 169),
                            GraphNodeKind::Folder => egui::Color32::from_rgb(208, 164, 83),
                            GraphNodeKind::File => egui::Color32::from_rgb(199, 115, 129),
                            GraphNodeKind::Host => egui::Color32::from_rgb(224, 139, 86),
                        };
                        let is_selected = selected == Some(id);
                        if is_selected {
                            painter.circle_stroke(
                                position,
                                radius + 4.0,
                                egui::Stroke::new(2.0_f32, egui::Color32::WHITE),
                            );
                        }
                        painter.circle_filled(position, radius, color);
                        if (self.show_graph_labels
                            && (self.simplified_map || self.graph_zoom > 0.52))
                            || is_selected
                        {
                            let label_color = if is_selected {
                                egui::Color32::WHITE
                            } else {
                                color.gamma_multiply(0.92)
                            };
                            painter.text(
                                position + egui::vec2(radius + 4.0, 0.0),
                                egui::Align2::LEFT_CENTER,
                                &node.label,
                                egui::FontId::proportional(if self.simplified_map {
                                    9.0
                                } else {
                                    10.5
                                }),
                                label_color,
                            );
                        }
                    }
                    if self.graph.nodes.is_empty() {
                        painter.text(
                            rect.center(),
                            egui::Align2::CENTER_CENTER,
                            "Waiting for process and TCP observations…",
                            egui::FontId::proportional(15.0),
                            egui::Color32::LIGHT_GRAY,
                        );
                    }
                    if response.hovered() {
                        response.on_hover_text(
                            "Drag nodes to rearrange · Drag empty space to pan · Scroll to zoom",
                        );
                    }
                },
            );
            ui.separator();
            ui.allocate_ui_with_layout(
                egui::vec2(details_width, available.y),
                egui::Layout::top_down(egui::Align::Min),
                |details_ui| {
                    details_ui.heading("Details");
                    details_ui.add_space(8.0);
                    if let Some(node) = self
                        .selected_graph_node
                        .as_ref()
                        .and_then(|id| self.graph.nodes.get(id))
                    {
                        details_ui.strong(&node.label);
                        details_ui.label(match node.kind {
                            GraphNodeKind::Application => "Application",
                            GraphNodeKind::Process => "Process",
                            GraphNodeKind::Endpoint => "Network endpoint",
                            GraphNodeKind::Folder => "Monitored folder",
                            GraphNodeKind::File => "File activity",
                            GraphNodeKind::Host => "Remote host",
                        });
                        details_ui.separator();
                        details_ui.label(&node.details);
                        details_ui.add_space(10.0);
                        details_ui.label("Related nodes");
                        let related: Vec<_> =
                            self.graph
                                .edges
                                .iter()
                                .filter_map(|edge| {
                                    let other = if &edge.from == &node.id {
                                        Some(&edge.to)
                                    } else if &edge.to == &node.id {
                                        Some(&edge.from)
                                    } else {
                                        None
                                    }?;
                                    self.graph.nodes.get(other).map(|related| {
                                        (related.label.as_str(), edge_label(edge.kind))
                                    })
                                })
                                .collect();
                        egui::ScrollArea::vertical()
                            .max_height(240.0)
                            .show(details_ui, |ui| {
                                for (label, relationship) in related {
                                    ui.label(format!("{relationship} · {label}"));
                                }
                            });
                    } else {
                        details_ui.label("Select a node to inspect its data and relationships.");
                        details_ui.add_space(8.0);
                        details_ui.label(format!("Processes: {}", self.processes.len()));
                        details_ui.label(format!("TCP endpoints: {}", self.connections.len()));
                        details_ui.weak(&self.network_status);
                    }
                },
            );
        });
        ui.add_space(3.0);
        ui.weak("Live force layout · Painter rendering · TCP endpoint metadata only");
    }

    fn file_activity_explorer(&mut self, ui: &mut egui::Ui) {
        ui.heading("File Activity");
        ui.label("Only folders you select are monitored. File contents are never opened.");
        ui.horizontal(|ui| {
            if ui.button("Choose folder…").clicked() {
                if let Some(path) = rfd::FileDialog::new().pick_folder() {
                    if let Some(commands) = &self.file_commands {
                        if let Err(error) = commands.try_send(FileWatchCommand::Add(path)) {
                            self.file_status = format!("Could not queue folder watch: {error}");
                        }
                    }
                }
            }
            ui.label(&self.file_status);
        });
        ui.separator();
        ui.label("Watched folders");
        let mut remove = Vec::new();
        for folder in &self.watched_folders {
            ui.horizontal(|ui| {
                ui.label(folder.display().to_string());
                if ui.small_button("Remove").clicked() {
                    remove.push(folder.clone());
                }
            });
        }
        for folder in remove {
            if let Some(commands) = &self.file_commands {
                let _ = commands.try_send(FileWatchCommand::Remove(folder));
            }
        }
        ui.separator();
        ui.horizontal(|ui| {
            ui.label("Recent file events");
            ui.text_edit_singleline(&mut self.file_search);
        });
        egui::ScrollArea::vertical().show(ui, |ui| {
            for event in self
                .file_events
                .iter()
                .rev()
                .filter(|event| {
                    format!("{event:?}")
                        .to_lowercase()
                        .contains(&self.file_search.to_lowercase())
                })
                .take(1000)
            {
                ui.label(format!("{} · {event:?}", event.observed_at_ms()));
            }
        });
    }

    fn home_page(&mut self, ui: &mut egui::Ui) {
        ui.heading("AFTERIMAGE");
        ui.label("Live system activity at a glance.");
        ui.add_space(12.0);
        ui.horizontal_wrapped(|ui| {
            egui::Frame::group(ui.style()).show(ui, |ui| {
                ui.label("Processes");
                ui.heading(self.processes.len().to_string());
            });
            egui::Frame::group(ui.style()).show(ui, |ui| {
                ui.label("TCP connections");
                ui.heading(self.connections.len().to_string());
            });
            egui::Frame::group(ui.style()).show(ui, |ui| {
                ui.label("Watched folders");
                ui.heading(self.watched_folders.len().to_string());
            });
            egui::Frame::group(ui.style()).show(ui, |ui| {
                ui.label("Saved sessions");
                ui.heading(self.sessions.len().to_string());
            });
        });
        ui.add_space(12.0);
        ui.horizontal(|ui| {
            if ui.button("Open Live Map").clicked() {
                self.active_section = AppSection::LiveMap;
            }
            if ui.button("Open Timeline").clicked() {
                self.active_section = AppSection::Timeline;
            }
            if ui.button("Manage collectors").clicked() {
                self.active_section = AppSection::Collectors;
            }
            if ui.button("Settings").clicked() {
                self.active_section = AppSection::Settings;
            }
        });
        ui.add_space(12.0);
        ui.label(format!(
            "Process collector: {}",
            if self.process_running {
                "Running"
            } else {
                "Stopped"
            }
        ));
        ui.label(format!(
            "Network collector: {}",
            if self.network_running {
                "Running"
            } else {
                "Stopped"
            }
        ));
        ui.weak(&self.storage_status);
        if !self.last_event.is_empty() {
            ui.weak(&self.last_event);
        }
    }

    fn collectors_page(&mut self, ui: &mut egui::Ui) {
        ui.heading("Collectors");
        ui.label("Start or stop live process and TCP collection. File collection is limited to folders you select.");
        ui.add_space(10.0);
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.heading("Processes");
                ui.label(if self.process_running {
                    "Running · 1 second interval"
                } else {
                    "Stopped"
                });
                if self.process_running {
                    if ui.button("Stop").clicked() {
                        self.stop_process_collector();
                    }
                } else if ui.button("Start").clicked() {
                    self.start_process_collector();
                }
            });
            ui.label(format!(
                "{} active process identities",
                self.processes.len()
            ));
            ui.weak(&self.last_event);
        });
        ui.add_space(8.0);
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.heading("TCP endpoints");
                ui.label(if self.network_running {
                    "Running · IPv4 and IPv6 · 1 second interval"
                } else {
                    "Stopped"
                });
                if self.network_running {
                    if ui.button("Stop").clicked() {
                        self.stop_network_collector();
                    }
                } else if ui.button("Start").clicked() {
                    self.start_network_collector();
                }
            });
            ui.label(format!("{} active TCP connections", self.connections.len()));
            ui.weak(&self.network_status);
        });
        ui.add_space(8.0);
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.heading("File activity");
                ui.label(if self.watched_folders.is_empty() {
                    "Idle · no folders selected"
                } else {
                    "Watching selected folders"
                });
                if ui.button("Select folders").clicked() {
                    self.active_section = AppSection::FileActivity;
                }
                if !self.watched_folders.is_empty() && ui.button("Stop all").clicked() {
                    if let Some(commands) = &self.file_commands {
                        for folder in self.watched_folders.clone() {
                            let _ = commands.try_send(FileWatchCommand::Remove(folder));
                        }
                    }
                }
            });
            ui.label(format!("{} selected folder(s)", self.watched_folders.len()));
            ui.weak(&self.file_status);
        });
    }

    fn settings_page(&mut self, ui: &mut egui::Ui) {
        let before = AppSettings {
            light_theme: self.light_theme,
            simplified_map: self.simplified_map,
            show_graph_labels: self.show_graph_labels,
        };
        ui.heading("Settings");
        ui.label("Appearance and Live Map defaults.");
        ui.add_space(10.0);
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.heading("Appearance");
            ui.horizontal(|ui| {
                ui.label("Theme");
                if ui.selectable_label(!self.light_theme, "Dark").clicked() {
                    self.light_theme = false;
                }
                if ui.selectable_label(self.light_theme, "Light").clicked() {
                    self.light_theme = true;
                }
            });
        });
        ui.add_space(8.0);
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.heading("Live Map");
            ui.checkbox(&mut self.simplified_map, "Open in Overview mode");
            ui.checkbox(&mut self.show_graph_labels, "Show node labels");
            ui.label("Overview groups processes by application and TCP endpoints by remote host.");
        });
        ui.add_space(8.0);
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.heading("Privacy");
            ui.label("File monitoring is opt-in per folder. AFTERIMAGE does not read file contents or inspect network packets.");
        });
        let after = AppSettings {
            light_theme: self.light_theme,
            simplified_map: self.simplified_map,
            show_graph_labels: self.show_graph_labels,
        };
        if before != after {
            self.save_settings();
        }
    }

    fn compare_selected_sessions(&mut self) {
        let (Some(a), Some(b)) = (self.comparison_a, self.comparison_b) else {
            self.comparison_status = "Choose two sessions".into();
            return;
        };
        if a == b {
            self.comparison_status = "Choose two different sessions".into();
            return;
        }
        let Some(store) = self.event_store.as_ref() else {
            self.comparison_status = "Recording database unavailable".into();
            return;
        };
        match (store.events(a), store.events(b)) {
            (Ok(events_a), Ok(events_b)) => match compare_sessions(&events_a, &events_b) {
                Ok(comparison) => {
                    self.comparison = Some(comparison);
                    self.comparison_status = format!("Compared session #{a} with #{b}");
                }
                Err(error) => self.comparison_status = format!("Comparison failed: {error}"),
            },
            (Err(error), _) | (_, Err(error)) => {
                self.comparison_status = format!("Could not load session events: {error}")
            }
        }
    }

    fn comparison_explorer(&mut self, ui: &mut egui::Ui) {
        ui.heading("Session Comparison");
        ui.label("Only explicit lifecycle evidence confirms absence. Unknown means this session did not record enough evidence.");
        ui.horizontal(|ui| {
            egui::ComboBox::from_id_salt("comparison_session_a")
                .selected_text(
                    self.comparison_a
                        .and_then(|id| {
                            self.sessions
                                .iter()
                                .find(|s| s.id == id)
                                .map(|s| s.name.clone())
                        })
                        .unwrap_or_else(|| "Session A".into()),
                )
                .show_ui(ui, |ui| {
                    for session in &self.sessions {
                        ui.selectable_value(
                            &mut self.comparison_a,
                            Some(session.id),
                            format!("{} · #{}", session.name, session.id),
                        );
                    }
                });
            egui::ComboBox::from_id_salt("comparison_session_b")
                .selected_text(
                    self.comparison_b
                        .and_then(|id| {
                            self.sessions
                                .iter()
                                .find(|s| s.id == id)
                                .map(|s| s.name.clone())
                        })
                        .unwrap_or_else(|| "Session B".into()),
                )
                .show_ui(ui, |ui| {
                    for session in &self.sessions {
                        ui.selectable_value(
                            &mut self.comparison_b,
                            Some(session.id),
                            format!("{} · #{}", session.name, session.id),
                        );
                    }
                });
            if ui.button("Compare").clicked() {
                self.compare_selected_sessions();
            }
            ui.weak(&self.comparison_status);
        });
        let Some(comparison) = &self.comparison else {
            ui.weak("Select two saved sessions to compare their recorded observations.");
            return;
        };
        ui.separator();
        ui.columns(2, |columns| {
            columns[0].heading("Processes");
            let a_only = comparison
                .processes
                .iter()
                .filter(|p| {
                    p.state_a == Observation::Present && p.state_b == Observation::ConfirmedAbsent
                })
                .count();
            let b_only = comparison
                .processes
                .iter()
                .filter(|p| {
                    p.state_b == Observation::Present && p.state_a == Observation::ConfirmedAbsent
                })
                .count();
            let common = comparison
                .processes
                .iter()
                .filter(|p| p.state_a == Observation::Present && p.state_b == Observation::Present)
                .count();
            columns[0].label(format!(
                "Only A: {a_only} · Only B: {b_only} · Common: {common}"
            ));
            egui::ScrollArea::vertical()
                .max_height(280.0)
                .show(&mut columns[0], |ui| {
                    for process in &comparison.processes {
                        let label = process
                            .process_a
                            .as_ref()
                            .or(process.process_b.as_ref())
                            .map(|p| p.name.as_str())
                            .unwrap_or("Unknown process");
                        ui.label(format!(
                            "{label} · PID {} · A: {:?} · B: {:?}{}",
                            process.identity.pid,
                            process.state_a,
                            process.state_b,
                            if process.metadata_changed {
                                " · metadata changed"
                            } else {
                                ""
                            }
                        ));
                    }
                });
            columns[1].heading("Network and file activity");
            columns[1].label(format!(
                "TCP observations: A {}, B {}",
                if comparison.tcp_coverage_a {
                    "covered"
                } else {
                    "incomplete / unknown"
                },
                if comparison.tcp_coverage_b {
                    "covered"
                } else {
                    "incomplete / unknown"
                }
            ));
            columns[1].label(format!(
                "Connections added: {} · removed: {}",
                comparison.connections_added.len(),
                comparison.connections_removed.len()
            ));
            columns[1].label(format!(
                "Recorded file activity only in A: {} · only in B: {}",
                comparison.file_events_only_a.len(),
                comparison.file_events_only_b.len()
            ));
            egui::ScrollArea::vertical()
                .max_height(280.0)
                .show(&mut columns[1], |ui| {
                    for event in comparison.file_events_only_a.iter().take(200) {
                        ui.label(format!("A only · {event:?}"));
                    }
                    for event in comparison.file_events_only_b.iter().take(200) {
                        ui.label(format!("B only · {event:?}"));
                    }
                });
        });
    }

    fn network_explorer(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("Network Explorer");
            ui.separator();
            ui.label(format!("{} TCP endpoints", self.connections.len()));
            ui.separator();
            ui.weak(&self.network_status);
        });
        ui.horizontal(|ui| {
            ui.label("Filter");
            ui.text_edit_singleline(&mut self.network_search);
        });
        let process_names: HashMap<_, _> = self
            .processes
            .values()
            .map(|p| (p.identity.pid, p.name.as_str()))
            .collect();
        let query = self.network_search.to_lowercase();
        let mut rows: Vec<_> = self.connections.values().collect();
        rows.sort_by(|a, b| a.identity.cmp(&b.identity));
        egui::ScrollArea::both().show(ui, |ui| {
            egui::Grid::new("network_table")
                .striped(true)
                .show(ui, |ui| {
                    for heading in [
                        "Family", "Process", "PID", "Local", "Port", "Remote", "Port", "State",
                    ] {
                        ui.strong(heading);
                    }
                    ui.end_row();
                    for connection in rows {
                        let id = &connection.identity;
                        let process = id
                            .owning_pid
                            .and_then(|pid| process_names.get(&pid).copied())
                            .unwrap_or("Process unavailable");
                        let searchable = format!(
                            "{} {} {} {} {} {}",
                            id.local_addr,
                            id.local_port,
                            id.remote_addr,
                            id.remote_port,
                            process,
                            connection.state.label()
                        )
                        .to_lowercase();
                        if !searchable.contains(&query) {
                            continue;
                        }
                        ui.label(id.family.label());
                        ui.label(process);
                        ui.label(
                            id.owning_pid
                                .map_or_else(|| "Unknown".into(), |pid| pid.to_string()),
                        );
                        ui.label(format_scoped_address(id.local_addr, id.local_scope_id));
                        ui.label(id.local_port.to_string());
                        ui.label(format_scoped_address(id.remote_addr, id.remote_scope_id));
                        ui.label(id.remote_port.to_string());
                        ui.label(connection.state.label());
                        ui.end_row();
                    }
                });
        });
        ui.weak(
            "Live TCP endpoint metadata from IPv4/IPv6 tables. Packet contents are not inspected.",
        );
    }

    fn process_explorer(&mut self, ui: &mut egui::Ui) {
        self.drain_events();
        ui.horizontal(|ui| {
            ui.heading("Process Explorer");
            ui.separator();
            ui.label(format!("{} running", self.processes.len()));
            ui.separator();
            ui.weak(&self.last_event);
        });
        ui.add_space(8.0);
        ui.horizontal(|ui| {
            ui.label("Filter");
            ui.text_edit_singleline(&mut self.search);
            if ui.button("Clear").clicked() {
                self.search.clear();
            }
        });
        ui.add_space(6.0);

        let mut rows: Vec<_> = self.processes.values().collect();
        rows.sort_by(|a, b| {
            a.name
                .to_lowercase()
                .cmp(&b.name.to_lowercase())
                .then(a.identity.pid.cmp(&b.identity.pid))
        });
        let visible: Vec<_> = rows
            .into_iter()
            .filter(|process| {
                self.search.is_empty()
                    || process
                        .name
                        .to_lowercase()
                        .contains(&self.search.to_lowercase())
                    || process.executable_path.as_ref().is_some_and(|path| {
                        path.to_string_lossy()
                            .to_lowercase()
                            .contains(&self.search.to_lowercase())
                    })
                    || process.identity.pid.to_string().contains(&self.search)
            })
            .collect();
        let parents: HashMap<_, _> = self
            .processes
            .values()
            .map(|process| (process.identity.pid, process.name.as_str()))
            .collect();

        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                egui::Grid::new("process_table")
                    .striped(true)
                    .min_col_width(60.0)
                    .show(ui, |ui| {
                        for heading in ["Process", "PID", "Parent", "CPU", "Memory", "Executable"] {
                            ui.strong(heading);
                        }
                        ui.end_row();
                        for process in visible {
                            let selected = self.selected == Some(process.identity);
                            if ui.selectable_label(selected, &process.name).clicked() {
                                self.selected = Some(process.identity);
                            }
                            ui.label(process.identity.pid.to_string());
                            ui.label(
                                process
                                    .parent_pid
                                    .map(|pid| {
                                        format!(
                                            "{} ({pid})",
                                            parents.get(&pid).copied().unwrap_or("unknown")
                                        )
                                    })
                                    .unwrap_or_else(|| "—".into()),
                            );
                            ui.label(format!("{:.1}%", process.cpu_usage_percent));
                            ui.label(format_bytes(process.memory_bytes));
                            ui.label(
                                process
                                    .executable_path
                                    .as_ref()
                                    .map(|path| path.to_string_lossy().into_owned())
                                    .unwrap_or_else(|| "Unavailable".into()),
                            );
                            ui.end_row();
                        }
                    });
            });

        if let Some(selected) = self
            .selected
            .and_then(|identity| self.processes.get(&identity))
        {
            ui.separator();
            ui.strong(format!("{} · PID {}", selected.name, selected.identity.pid));
            ui.label(format!(
                "Identity start time: {} (Unix seconds)",
                selected.identity.start_time
            ));
            ui.label(format!(
                "Parent PID: {}",
                selected
                    .parent_pid
                    .map_or_else(|| "Unavailable".into(), |pid| pid.to_string())
            ));
            ui.label(format!("Metadata access: {:?}", selected.access));
            ui.label(format!(
                    "Executable: {}",
                    selected
                        .executable_path
                        .as_ref()
                        .map(|path| path.display().to_string())
                        .unwrap_or_else(
                            || "Unavailable (restricted or terminated during query)".into()
                        )
                ));
        }
        ui.add_space(4.0);
        ui.weak("CPU is sampled once per second; the initial sample may be provisional. Inaccessible executable paths are shown as unavailable.");
    }
}

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn format_timestamp(timestamp_ms: u64) -> String {
    format!("{}.{:03}s", timestamp_ms / 1000, timestamp_ms % 1000)
}

fn default_store() -> Result<EventStore, String> {
    let root = std::env::var_os("LOCALAPPDATA")
        .or_else(|| std::env::var_os("APPDATA"))
        .map(PathBuf::from)
        .ok_or_else(|| "Windows application data directory is unavailable".to_string())?;
    let directory = root.join("AFTERIMAGE");
    fs::create_dir_all(&directory).map_err(|error| error.to_string())?;
    EventStore::open(directory.join("recordings.sqlite3")).map_err(|error| error.to_string())
}

fn default_settings_path() -> Option<PathBuf> {
    std::env::var_os("LOCALAPPDATA")
        .or_else(|| std::env::var_os("APPDATA"))
        .map(PathBuf::from)
        .map(|root| root.join("AFTERIMAGE").join("settings.json"))
}

fn screen_position(
    rect: egui::Rect,
    pan: egui::Vec2,
    zoom: f32,
    position: GraphVec2,
) -> egui::Pos2 {
    rect.center() + pan + egui::vec2(position.x, position.y) * zoom
}

fn node_radius(kind: GraphNodeKind, zoom: f32) -> f32 {
    let base = match kind {
        GraphNodeKind::Application => 11.0,
        GraphNodeKind::Process => 8.5,
        GraphNodeKind::Endpoint => 7.0,
        GraphNodeKind::Folder => 10.0,
        GraphNodeKind::File => 6.5,
        GraphNodeKind::Host => 8.5,
    };
    base * zoom.sqrt().clamp(0.65, 1.5)
}

fn edge_label(kind: GraphEdgeKind) -> &'static str {
    match kind {
        GraphEdgeKind::ParentChild => "Parent of",
        GraphEdgeKind::Runs => "Runs",
        GraphEdgeKind::OwnsEndpoint => "Owns",
        GraphEdgeKind::ObservedTcp(_) => "TCP",
        GraphEdgeKind::Contains => "Contains",
        GraphEdgeKind::ConnectsTo => "Connects to",
    }
}

fn format_scoped_address(address: std::net::IpAddr, scope_id: u32) -> String {
    match address {
        std::net::IpAddr::V6(address) if scope_id != 0 => format!("{address}%{scope_id}"),
        _ => address.to_string(),
    }
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

impl eframe::App for AfterimageApp {
    fn update(&mut self, context: &egui::Context, _frame: &mut eframe::Frame) {
        context.set_visuals(if self.light_theme {
            egui::Visuals::light()
        } else {
            egui::Visuals::dark()
        });
        context.request_repaint_after(Duration::from_millis(250));
        self.drain_events();
        let _ = self.flush_pending(false);
        self.advance_playback();
        egui::SidePanel::left("navigation")
            .resizable(false)
            .default_width(190.0)
            .show(context, |ui| {
                ui.heading("AFTERIMAGE");
                ui.add_space(16.0);
                for section in AppSection::ALL {
                    if ui
                        .selectable_label(self.active_section == section, section.label())
                        .clicked()
                    {
                        self.active_section = section;
                    }
                }
            });
        egui::CentralPanel::default().show(context, |ui| match self.active_section {
            AppSection::Home => self.home_page(ui),
            AppSection::Processes => self.process_explorer(ui),
            AppSection::Network => self.network_explorer(ui),
            AppSection::FileActivity => self.file_activity_explorer(ui),
            AppSection::LiveMap => self.live_map(ui),
            AppSection::Graph => self.live_map(ui),
            AppSection::Timeline => self.timeline_explorer(ui),
            AppSection::Comparison => self.comparison_explorer(ui),
            AppSection::Collectors => self.collectors_page(ui),
            AppSection::Settings => self.settings_page(ui),
        });
        let _ = &self.runtime;
    }
}
