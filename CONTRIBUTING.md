# Contributing

Thanks for helping improve AFTERIMAGE. The project is experimental, so discuss large changes or new collection sources in an issue before investing in an implementation.

## Development setup

Use Windows 10/11 x64, stable Rust, the `x86_64-pc-windows-msvc` target, Visual Studio C++ build tools, and a Windows SDK. Start a Visual Studio Developer PowerShell so Cargo can find the linker and resource compiler.

## Checks

Before opening a pull request, run:

```powershell
cargo fmt --all -- --check
cargo test --workspace --locked
cargo build --workspace --locked
```

Add focused unit tests for stable domain behavior. Keep shared domain types in `afterimage-core`, OS integration in `afterimage-platform`, persistence in `afterimage-storage`, and graph algorithms independent of rendering in `afterimage-graph`.

## Collection boundaries

- Do not inspect packet contents or read file contents.
- File watching must remain opt-in for explicitly selected folders; never monitor entire disks automatically.
- Preserve uncertainty when collection did not observe enough to establish absence.
- Normalize collector output into domain events and report watcher/query errors rather than fabricating data.
