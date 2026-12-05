# AFTERIMAGE architecture

## Dependency direction

`afterimage-app` is the composition root and owns the egui/eframe presentation. It consumes normalized events from `afterimage-collectors`; that crate coordinates polling and lifecycle detection over `afterimage-platform` process snapshots. `afterimage-core` holds UI-independent shared domain vocabulary.

```text
afterimage-app (egui + eframe)
  ├── afterimage-core
  └── afterimage-collectors ──> afterimage-platform ──> afterimage-core

afterimage-storage ──> afterimage-core
afterimage-graph ────> afterimage-core
```

## Crate responsibilities

- **app:** window lifecycle, navigation, explorers, folder selection, and presentation.
- **core:** shared navigation types, process identity/snapshot, access state, and normalized process, TCP, and file events; independent of OS and UI.
- **collectors:** async process and TCP collection, explicit-folder file watching, cancellation, and lifecycle detection.
- **platform:** sysinfo-backed process inventory and OS-specific adapters.
- **storage:** SQLite sessions, event persistence, deterministic replay, and export.
- **graph:** rendering-independent application/process/endpoint/file topology and force-directed layouts for overview and full-detail views.

## Process collection (Phase 1)

The collector polls at one-second intervals. Process refresh work runs on Tokio's blocking pool so OS enumeration does not stall the UI executor. A cancellation token stops the loop; a query already in progress is joined before the collector returns. Events carry a Unix-millisecond observation time and a process snapshot. Identity is `(PID, start time)`, so PID reuse emits an exit for the prior lifetime followed by a start for the new one.

Executable paths are optional because operating-system access can be restricted or a process can exit during metadata retrieval. A partial access marker accompanies unavailable paths. Processes no longer present in a completed inventory produce exit events with their last known snapshot.

## TCP collection (Phase 2)

On Windows, `afterimage-platform` queries `GetExtendedTcpTable` with owner-PID tables for IPv4 and IPv6. TCP table buffers are size-probed and retried if they grow during collection. Endpoint ports are decoded from network byte order, IPv6 scope IDs are preserved, and unknown TCP state values remain representable.

The async network collector polls independently of the process collector and emits opened, updated, closed, and collection-status events. Its identity uses address family, local/remote address and port, IPv6 scope IDs, and owning PID. If one family cannot be queried, its last observed endpoints are retained and no false closures are generated for that family. The explorer correlates owning PIDs against the current process inventory; process information can be absent or briefly out of sync when processes exit or PIDs are reused.

Collection is limited to operating-system TCP endpoint metadata. No packet contents are read.


## Live Map (Phase 3)

`afterimage-graph` builds a renderer-independent graph from the live process and TCP collector maps. It creates application nodes grouped by executable, process nodes keyed by PID plus start time, and endpoint nodes for local and remote TCP endpoints. Parent-child, process-application, process-endpoint ownership, and observed TCP edges represent the collected relationships. Rebuilds retain positions for nodes that remain present.

The force layout uses local spatial buckets for node repulsion, spring forces for graph relationships, gravity toward the map center, velocity damping, and pinning for dragged nodes. The overview groups process instances by application and TCP endpoints by remote host; the full-detail view keeps individual process lifetimes and endpoint ports. The egui application owns view state and `Painter` interaction: zoom, pan, search, filters, selection, and details. It has no graph force or topology logic.

## File activity (Phase 5)

The File Activity view uses a native folder picker and sends add/remove commands to the async `notify` collector. Only explicitly selected directories are watched; disk roots and nested/overlapping watches are refused. Notifications become normalized created, modified, deleted, renamed, status, or warning events. The collector does not enumerate folder contents or read file contents. The explorer shows recent events and active roots; the graph adds folder/file nodes and containment edges. Recorded file events are persisted through the normal event store and replayed from the event stream.


## Timeline and replay (Phase 4)

`afterimage-storage` owns the SQLite schema and applies ordered, transactional migrations recorded in `schema_migrations`. Recording sessions contain normalized process, TCP, and file events serialized as JSON with indexed event metadata. Batch writes are committed together. Timeline order is deterministic by observation time, source, entity key, kind, then canonical payload.

Replay folds the ordered events through an inclusive cursor into process, TCP, and file event state. Seeking reconstructs state from the event stream; the graph crate rebuilds the corresponding graph from those maps. Playback advances the cursor at the selected speed, and stopped sessions can be searched and exported as versioned JSON.

## Session comparison (Phase 6)

Comparison operates on persisted events from two saved sessions. Process lifetimes use PID plus start time; metadata deltas compare name, parent PID, executable path, and access state. A process is confirmed absent only with a recorded exit. TCP changes require an open observation on one side and a recorded close on the other; successful TCP collection status is reported separately as coverage. Unobserved entities remain unknown. File differences are exact differences between recorded activity events and do not claim that unrecorded files were absent.
