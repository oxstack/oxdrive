# oxdrive

A Dropbox-style hybrid Google Drive client written in Rust, starting as a CLI + background daemon on Linux and architected for a cross-platform GPUI desktop app (Linux & macOS).

## What oxdrive Does

- **Unified mounted folder (`~/GoogleDrive`):** Browse your entire Google Drive locally with zero upfront disk usage for remote-only files.
- **Hybrid sync (Pinned vs. Online-Only):** Pin folders or files to keep them permanently synced offline; leave everything else online-only with on-demand hydration into a bounded LRU cache.
- **Transparent local editing & automatic write-back:** Open any regular file (`.docx`, `.pdf`, text, code, images), edit it with your normal local tools, and let `oxdrive-daemon` sync saved generations back to Google Drive automatically.
- **Multi-scope ready:** Architected from day 1 for `My Drive`, `Shared drives`, `Shared with me`, and Drive shortcuts without schema rewrites.
- **CLI first, GPUI later:** Every piece of state flows over a versioned Unix socket IPC protocol (`oxdrive-ipc`), so `oxdrive-cli` and the future `oxdrive-ui` GPUI app share the exact same daemon and event model.

## Workspace Layout

```text
oxdrive/
├── crates/
│   ├── oxdrive-core/     # Item/version model, SQLite replica, content store, Drive v3 API, auth
│   ├── oxdrive-vfs/      # Linux FUSE3 adapter (fuser)
│   ├── oxdrive-ipc/      # Versioned Unix socket protocol (snapshot + resumable events)
│   ├── oxdrive-daemon/   # Background daemon (mount, SQLite writer, sync workers, IPC server)
│   └── oxdrive-cli/      # CLI client (`oxdrive`)
├── DESIGN.md             # Full architecture, schema, contracts, and Phase 0–5 roadmap
└── README.md
```

## Roadmap Summary

- **Phase 0 — Foundation & Op-Trace Spike** *(in progress)*: Cargo workspace, OAuth2 PKCE + OS keychain, `DriveApi` trait with real client and in-memory `FakeDrive`, recorded editor/file-manager FUSE op traces, CI.
- **Phase 1 — Read-Only Linux Mount:** `My Drive` projection over FUSE3, gap-free crawl + Changes cursor, progressive hydration + LRU cache, caller-based hydration policy, `.gdoc`/`.gsheet`/`.gslides` launchers.
- **Phase 2 — Selective Sync (`pin`/`unpin`):** Recursive pin policies, background hydration workers, eviction, offline reads, resumable IPC stream.
- **Phase 3 — Writable Linux MVP:** Create, edit, editor saves preserving Drive IDs (settle window + op coalescing), rename, mkdir, trash, durable immutable-generation upload queue, revision-based conflict recovery.
- **Phase 4 — Shared Namespace:** `Shared drives/`, `Shared with me/`, shortcuts, and per-operation capability enforcement, with tables added by migration.
- **Phase 5 — GPUI App (Linux & macOS):** `oxdrive-ui` (GPUI) over the same IPC, plus macOS mount backend (FUSE-T or Replicated File Provider).

See [DESIGN.md](./DESIGN.md) for the complete technical specification and [AGENTS.md](./AGENTS.md) for contributor and agent rules.
