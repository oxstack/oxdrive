# AGENTS.md

Instructions for any agent (or human) working in this repository.

## Read first

`DESIGN.md` is the spec. Section 9 (invariants) outranks everything else in it. If a task conflicts with an invariant, stop and raise it instead of working around it.

## Where the project is

Phases 0–5 implemented — **Early Alpha** (MIT License; tested in CI against `FakeDrive`, 44-seed simulator, and real Linux FUSE3; see **Verification status** below for what still needs real desktop testing before production use):
- Phase 0: Workspace scaffold, OAuth2 PKCE + strict OS keyring store (no plaintext file fallback), `DriveApi` + `FakeDrive`, FUSE3 op-trace logger (`oxdrive trace`) with 4 scripted Linux traces in `tests/traces/`, GitHub Actions CI (`OXDRIVE_REQUIRE_FUSE_TESTS=1`), live Drive v3 smoke & concurrency probes confirmed against a real account.
- Phase 1–2 + Read Hardening:
  - Non-blocking async FUSE3 `read()` (spawns on Tokio so slow downloads never freeze `ls`/`stat`).
  - Dedicated read-only SQLite WAL connection for FUSE metadata + incremental `reconcile_dirents_for_items` on delta polls.
  - Sniff budget (128 KiB head & tail range requests for header sniffs and zip/mp4/PDF seek-to-end) + cancel-on-close for unpinned downloads + full `/proc/<pid>/cmdline` basename & 15-char `comm` caller policy.
  - Crawl/change-feed alignment (`corpora=user`, `trashed = false`, collaborator-owned items included, stale dirents deleted on unknown-parent moves).
  - HTTP client timeouts, 429 (`Retry-After`) + 5xx exponential backoff, separate `crawling` -> `replaying` -> `active` states, expired 410 `pageToken` auto-recovery, and streaming `UploadPayload::File` (no whole-file `Vec<u8>` RAM buffering).
  - Per-item retry backoff in `HydrationWorker`, superseded pinned/cached blob cleanup, orphaned staging cleanup on startup, and IPC/mount started before initial crawl.
- Phase 3 + Write Hardening (Writable Linux MVP & Bidirectional Sync):
  - Migrations v4 + v6 (`dirty_markers` with `open_writers`, `generations`, `operations` with `conflict_pregenerated_id`, `conflicts`).
  - Settle-window op coalescer (`coalesce.rs`) gating snapshots & `create_file` on `open_writers == 0` with per-item `WorkingFileLocks` (fixing slow temp-then-rename saves > settle window and torn mid-write uploads; startup-only crash recovery resets `open_writers`).
  - Streaming resumable `UploadWorker` (`uploader.rs`) with `Content-Range` session resume (`308`), pre-generated conflict-copy IDs, `FICLONE` reflink snapshot fallback, paginated `revisions.list` with pruned-base detection, `mtime` preservation, and local-state revert on `403` rename/trash.
  - Writable Linux FUSE3 adapter (`oxdrive-vfs/src/writable.rs`) with non-blocking async write-open base hydration, `flush()` EIO error propagation, `utimensat`/`mtime` preservation, `O_TRUNC` base-hydration skip, and atomic-rename inode aliasing.
  - Daemon writable mount & `UploadWorker` integration, `oxdrive sync --wait`, `oxdrive conflicts`, and `oxdrive daemon install` (`systemd --user` unit with `fusermount3 -u -z`).
- Phase 4 (Shared Namespace & Capabilities):
  - Migration v5 (`scopes`, `scope_items`, `view_entries`, `shortcut_targets`), per-Shared-Drive `changes.list(driveId=...)` feeds under `/Shared drives/<Drive>/`, query-backed `/Shared with me/` view for direct non-member shares and inaccessible parents.
  - Cycle-safe shortcut resolution exposed as relative POSIX symlinks (`readlink`), local capability enforcement, cross-scope `EXDEV`, and revocation-during-edit conflict rescue into `My Drive`.
- Phase 5 (OX Workbench GPUI Desktop App — Linux first, modular for macOS & future mobile/multi-provider):
  - Additive IPC endpoints (`ListChildren`, `StorageStats`, `SetPaused`, `RecentActivity`) in `oxdrive-ipc` + `oxdrive-daemon`.
  - Pure platform-agnostic UI state/theme crate (`crates/oxdrive-ui-core`): OX Arcade Dark/Light house palette + live Omarchy `colors.toml` parser with WCAG 4.5:1 contrast guard, tree/filter/search/transfer/conflict reducers, and transport-agnostic `DaemonClient` trait.
  - Native GPUI desktop app (`crates/oxdrive-ui`): Concept B (**OX Workbench** 2-pane layout auto-collapsing to compact Quick Deck below 640 px), live Omarchy theme watcher, Home/Offline Folders/Conflicts/Settings views, SHA-256 verified auto-update (`oxdrive update` + background UI checker), and `.desktop` launcher (`packaging/dev.oxstack.oxdrive.desktop`).
  - Conflict resolution currently ships non-destructive `Keep Both (Mark Resolved)` only until conflict side-tracking and content promotion are implemented and tested.

### Verification status
- **Verified automatically (unit + 44-seed simulator + real Linux FUSE3 over `FakeDrive`):**
  - 12-seed read/pin simulator, 16-seed bidirectional write simulator, and 16-seed virtual-clock open-handle simulator (verifying Section 9 invariants 1–9 including slow saves > 3 s and zero torn uploads).
  - Real Linux FUSE3 e2e tests (`fuse_readonly`, `fuse_writable` with live `/usr/bin/vim` + non-blocking write-open + `mtime`, `fuse_shared_namespace` with symlinks & real POSIX `EXDEV`).
  - Replay of all 4 scripted traces in `tests/traces/` (`vim`, Python atomic rename, Python in-place truncate).
  - `oxdrive-ui-core` unit + Unix-socket IPC integration tests + `oxdrive-ui` GPUI binary build.
- **Verified live against a real Google Drive account:**
  - Phase 0 smoke & concurrency probes (no CAS confirmed, `generateIds` honored, interleaved revision detection confirmed) and a 78k-item read-only crawl + FUSE3 mount.
- **Not yet verified on a real desktop / real writable Drive account:**
  - Real GUI desktop traces from VS Code, LibreOffice, Nautilus, and Dolphin (LibreOffice is currently covered by synthetic trace tests only).
  - Live check against a real Drive account that shared folders under `/Shared with me/` list their nested contents accurately.
  - Multi-day live soak test of the writable mount + `oxdrive-ui` against a throwaway Drive folder / test account.
  - macOS mount backend (FUSE-T vs Replicated File Provider) and macOS app bundle (Phase 5b).

Next, in order:

1. Record real desktop traces (VS Code, LibreOffice, Nautilus/Dolphin), verify live shared-folder listing, and soak-test writable mount + `oxdrive-ui` on a throwaway Drive folder.
2. Phase 5b: macOS mount backend + `.app` bundle (and optional multi-provider / mobile frontend over `oxdrive-ui-core` + `oxdrive-ipc`).

Do not start a later phase's work early. In particular: no shared-drive tables or macOS platform code before their phase.

## Hard rules

- **Schema:** a table is created by a migration in the phase that first uses it. Never edit a shipped migration; add a new one.
- **Core stays platform-free:** no FUSE, POSIX fd, or Apple types in `oxdrive-core`.
- **Drive access only through `DriveApi`.** No `reqwest` calls outside the real client implementation.
- **One SQLite writer** (the daemon). Every multi-row state change is one transaction.
- **Conflicts are decided by `head_revision_id` + checksum.** Never by the Drive `version` integer, never by `modified_time`.
- **Never delete or trash on the basis of absence** from a crawl page or a failed poll. Only an explicit `removed`/`trashed` change event removes anything.
- **Never upload over a remote revision you did not base on.** Make a conflict copy.
- **A read returns correct bytes or an error.** No zero-fill, no short reads presented as success.
- **Durability order matters.** Follow the commit order in DESIGN.md Section 3 exactly; do not reorder `fsync`/`rename`/transaction steps.
- **Tokens** (access and refresh) go to the OS keyring only. Never to logs, config files, test fixtures, or commits. The desktop OAuth client ID/secret may live in `config.toml` (Google does not treat a desktop client secret as confidential), but never in commits or logs.

## Testing

- Sync logic is tested against `FakeDrive` with property tests asserting the Section 9 invariants. A failing seed gets committed as a regression test.
- `wiremock` is only for the real HTTP client's request shape, pagination, and retries.
- Anything touching the save path must replay every trace in `tests/traces/`.
- Live probes (`oxdrive probe ...`) are manual. They must never run in CI and never run against an account without the user asking.
- A feature is done when its phase exit criteria in DESIGN.md Section 7 pass, not when it compiles.

## Working style

- Small PRs, one concern each. Run `cargo fmt`, `cargo clippy -D warnings`, `cargo test` before pushing.
- If Drive behaves differently from what DESIGN.md assumes, write the observed behaviour into DESIGN.md in the same PR as the code that depends on it.
- If you need to change an invariant, a phase boundary, or the data model, change DESIGN.md first in its own PR and get it approved.
- Prefer fewer mechanisms. If a general rule (for example the settle window) covers a case, do not add a special case next to it.
