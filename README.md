# AFTERIMAGE

AFTERIMAGE is an experimental native Windows application for observing process, TCP endpoint, and user-selected folder activity. It is built in Rust with egui/eframe.

The project is under active development. Treat it as a prototype: collection coverage depends on operating-system permissions and watcher health, and the UI and data model may change.

## Screenshots

Captured from the running Windows application:

### Settings

![AFTERIMAGE settings screen](docs/screenshots/settings.jpg)

### Timeline and replay

![AFTERIMAGE timeline and replay screen](docs/screenshots/timeline.jpg)

## Features

- **Processes:** discover running processes, track start/exit and PID reuse, and show parent PID, executable path when available, CPU, and memory.
- **Network:** observe IPv4/IPv6 TCP endpoints, ports, state, and owning PID when Windows provides it. AFTERIMAGE does not capture packets or inspect packet contents.
- **Live Map / Graph:** switch between an overview grouped by application and remote host, and a full detail graph with individual process identities and endpoints. Search, filter, drag, pan, zoom, and inspect node details.
- **File Activity:** explicitly choose folders to watch for create, modify, delete, and rename notifications. Entire disks are never selected automatically. File contents are not read.
- **Timeline:** record collector events to local SQLite sessions; search, seek, play at different speeds, reconstruct graph state, and export a session as JSON.
- **Compare Sessions:** compare saved sessions while marking unobserved entities as unknown instead of claiming they were absent.
- **Collectors and Settings:** start or stop process/TCP collection, manage watched folders, and choose theme and graph defaults.

## Requirements

- Windows 10 or 11, x64
- Rust stable with the `x86_64-pc-windows-msvc` target
- Visual Studio 2022 or Build Tools with **Desktop development with C++** and a Windows SDK

The MSVC compiler and Windows SDK are required for native dependencies and Windows IP Helper integration.

## Build and run

Open a Visual Studio Developer PowerShell, or initialize the MSVC environment before running Cargo:

```powershell
cargo fmt --all -- --check
cargo test --workspace --locked
cargo build --workspace --locked
cargo run -p afterimage-app --locked
```

The app's local database and settings are stored under `%LOCALAPPDATA%\AFTERIMAGE` (or `%APPDATA%\AFTERIMAGE` when `LOCALAPPDATA` is unavailable). Exported session files are created at the path selected by the user.

## Workspace

| Crate | Responsibility |
| --- | --- |
| `afterimage-app` | Native UI, navigation, explorers, settings, and composition |
| `afterimage-core` | Shared domain models and normalized events |
| `afterimage-collectors` | Async process/TCP collection and explicit-folder file watching |
| `afterimage-platform` | OS process inventory and Windows IP Helper TCP tables |
| `afterimage-storage` | SQLite sessions, event search, replay, comparison, and export |
| `afterimage-graph` | Rendering-independent graph models and force-directed layouts |

See [the architecture notes](docs/architecture.md) for crate boundaries and event/replay behavior. See [CONTRIBUTING.md](CONTRIBUTING.md) for development checks.

## Privacy and collection limits

AFTERIMAGE stores process metadata, TCP endpoint metadata, and file activity notifications in local recording sessions when recording is active. File monitoring starts only for folders explicitly selected by the user. It reads filesystem metadata for event classification, never file contents. Network monitoring reads operating-system TCP tables and does not inspect packet data. Collection can be incomplete when Windows denies access or a collector reports an error/overflow.

## License

Licensed under the [MIT License](LICENSE).
