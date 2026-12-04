# AGENTS.md

Instructions for any agent (or human) working in this repository.

## Read first

`DESIGN.md` is the spec. Section 9 (invariants) outranks everything else in it. If a task conflicts with an invariant, stop and raise it instead of working around it.

## Where the project is

Phases 0–4 implemented and verified. Done:
- Phase 0: Workspace scaffold, OAuth2 PKCE + strict keyring store (`OXDRIVE_TOKEN_STORE=file` explicit opt-in only), `DriveApi` + `FakeDrive`, FUSE3 op-trace logger (`oxdrive trace`) with 4 recorded Linux editor traces in `tests/traces/`, GitHub Actions CI, live Drive v3 smoke & concurrency probes confirmed against a real account.
- Phase 1–2 + Hardening Pass:
  - Non-blocking async FUSE3 `read()` (spawns on Tokio so slow downloads never freeze `ls`/`stat`).
  - Dedicated read-only SQLite WAL connection for FUSE metadata + incremental `reconcile_dirents_for_items` on delta polls.
  - Sniff budget (128 KiB head & tail range requests for header sniffs and zip/mp4/PDF seek-to-end) + cancel-on-close for unpinned downloads + full `/proc/<pid>/cmdline` basename & 15-char `comm` caller policy.
  - Crawl/change-feed alignment (`corpora=user`, `trashed = false`, collaborator-owned items included, stale dirents deleted on unknown-parent moves).
  - HTTP client timeouts, 429 (`Retry-After`) + 5xx exponential backoff, separate `crawling` -> `replaying` -> `active` states, expired 410 `pageToken` auto-recovery, and streaming `UploadPayload::File` (no whole-file `Vec<u8>` RAM buffering).
  - Per-item retry backoff in `HydrationWorker` (one 403/failing file never throttles pinning), superseded pinned/cached blob cleanup, orphaned staging cleanup on startup, and IPC/mount started before initial crawl.
- Phase 3 (Writable Linux MVP & Bidirectional Sync):
  - Migration v4 (`dirty_markers`, `generations`, `operations`, `conflicts`) and local-mutation guards in remote reconciliation.
  - Settle-window op coalescer (`coalesce.rs`) replay-tested against every trace in `tests/traces/` plus Vim `backupcopy=no` and LibreOffice `.~lock.*#` patterns.
  - Streaming resumable `UploadWorker` (`uploader.rs`) with `FICLONE` reflink snapshot fallback, strict 4-step crash-safe commit order, pre-generated ID lost-response recovery, pre-upload divergence conflict copies, and post-upload `revisions.list` interleaved-revision recovery (Section 5.4).
  - Seeded randomized property-test simulator (`tests/simulator_invariants.rs`: 12 read/pin seeds + 16 bidirectional write seeds) plus kill-at-every-failpoint crash-recovery tests (`tests/phase3_write_sync.rs`).
  - Writable Linux FUSE3 adapter (`oxdrive-vfs/src/writable.rs`) with coherent working files, `O_TRUNC` base-hydration skip, `fsync` dirty markers, atomic-rename inode aliasing, and real Linux FUSE3 + live Vim e2e verification (`tests/fuse_writable.rs`).
  - Daemon writable mount & `UploadWorker` integration, `oxdrive sync --wait`, `oxdrive conflicts`, and `oxdrive daemon install` (`systemd --user` unit with `fusermount3 -u -z`).
- Phase 4 (Shared Namespace & Capabilities):
  - Migration v5 (`scopes`, `scope_items`, `view_entries`, `shortcut_targets`) and `scopes.rs`.
  - Multi-feed `SyncEngine`: independent per-Shared-Drive `changes.list(driveId=...)` feeds under `/Shared drives/<Drive>/` (never relying on user feed for member Shared Drives) plus query-backed `/Shared with me/` view anchoring direct non-member shares and inaccessible-parent items.
  - Cycle-safe shortcut resolution exposed as relative POSIX symlinks (`FileType::Symlink` + `readlink`) in `oxdrive-vfs`, with dangling `.oxdrive-broken-shortcut-*` targets for broken shortcuts.
  - Per-operation Drive capability enforcement (`can_add_children`, `can_edit`, `can_rename`, `can_trash`, read-only synthetic scope containers), cross-scope `EXDEV` across `My Drive` / `Shared drives` / `Shared with me`, and revocation-during-edit conflict rescue into `My Drive` (both polled removals and live `403`/`404` denials).

Next, in order:

1. Phase 5: `oxdrive-ui` GPUI app (Linux & macOS) + macOS mount backend.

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
