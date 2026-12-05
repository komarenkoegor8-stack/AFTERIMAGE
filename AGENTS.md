# Repository guidance

## Project scope
- AFTERIMAGE is a native Rust application organized as a Cargo workspace.
- Keep dependencies flowing from the app toward domain crates; core must remain independent of UI and platform details.
- Process discovery, TCP endpoint metadata, and user-selected folder activity are in scope. Do not inspect packet contents or file contents. Never monitor entire disks; only watch explicitly selected folders.

## Engineering conventions
- Prefer small, documented public APIs and explicit error types when behavior is introduced.
- Put shared domain types and invariants in `afterimage-core`.
- Keep operating-system integrations in `afterimage-platform`; persistence in `afterimage-storage`; graph models and layout independent of rendering in `afterimage-graph`.
- Add unit tests beside the code for stable domain behavior. Run `cargo fmt --all`, `cargo test --workspace`, and `cargo build --workspace` when changing Rust code.
- Avoid introducing unsafe code unless a platform integration requires it and the safety rationale is documented.
