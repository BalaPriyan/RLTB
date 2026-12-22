# Security — mltb-rust

- `#![forbid(unsafe_code)]` is enforced at the workspace level (`[workspace.lints.rust]`).
- `unwrap_used`, `expect_used`, `panic`, and `dbg_macro` are denied by Clippy across all workspace crates.
- All MTProto errors and transport failures are sanitized with `redact_secrets!` / `redact_secret_slice!` before logging or returning.
- `.env` and `*.session*` files are excluded from Git and Docker build contexts.
- `Dockerfile` runs as an unprivileged `mltb` user in a minimal `debian:bookworm-slim` runtime image.
- Never place real credentials in `.env.example` or `config.example.toml`.
