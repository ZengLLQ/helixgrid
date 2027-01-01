# Contributing to HelixGrid

Thank you for your interest in contributing to **HelixGrid**!

## Tech Stack

- Multi-crate Rust workspace + Slint UI, Windows Job Objects, Named Pipe IPC, SQLite WAL

## Getting Started

1. Fork the repository and create a topic branch from the default branch:
   ```bash
   git checkout -b feat/your-feature
   ```
2. Set up your local development environment:
   ```bash
   cargo fetch
   ```
3. Run verification before opening a pull request:
   ```bash
   cargo fmt --check && cargo clippy --workspace && cargo test --workspace
   ```

## Guidelines

- Follow the repository's `rustfmt.toml` and `clippy.toml` rules and keep platform-specific Win32 logic isolated in `crates/helixgrid-platform-windows`.
- Keep pull requests focused on a single logical change.
- Follow existing formatting and lint conventions in the repository.
- Add or update tests whenever you fix a bug or introduce new behavior.
