# oxdrive Architecture & Implementation Plan

> Organization: `oxstack/oxdrive`
> Model: **Durable local replica + pluggable platform filesystem adapter**

---

## 1. Design Principles

1. **Saved locally vs. confirmed by Drive are distinct states.**
   An editor `fsync` makes bytes and upload intent durable on local disk immediately (even offline). Remote confirmation is asynchronous and inspectable via `oxdrive status` or awaited explicitly via `oxdrive sync --wait`.
2. **Core is platform-agnostic.**
   `oxdrive-core` owns item identities, versioned content, namespace mutations, durability, pin policies, and a replayable `local_changes` log. It contains **zero** POSIX inodes, file descriptors, FUSE flags, or Apple File Provider types.
3. **All scopes modeled from day 1.**
   Phase 1 projects `My Drive`, while the SQLite schema and sync architecture already accommodate `Shared drives`, `Shared with me`, shortcuts, inaccessible parents, and per-operation Drive capabilities so Phase 4 requires no rewrite.
4. **CLI first, GPUI second over one IPC contract.**
   `oxdrive-daemon` exposes a user-private Unix domain socket with snapshot + resumable event streaming (`oxdrive-ipc`). Both `oxdrive-cli` and the future `oxdrive-ui` (GPUI on Linux & macOS) are thin clients over the same protocol.

---

## 2. Workspace Architecture

```text
oxstack/oxdrive/
├── crates/
│   ├── oxdrive-core/     # Auth (OAuth2 PKCE + keychain), Drive v3 client, SQLite replica,
│   │                     # blob/staging store, sync engine, item protocol
│   ├── oxdrive-vfs/      # Linux FUSE3 adapter (`fuser`): inodes, open handles, dirents,
│   │                     # page-cache invalidation, POSIX -> core transactions
│   ├── oxdrive-ipc/      # Versioned Unix socket protocol (commands, status snapshots,
│   │                     # resumable event cursor)
│   ├── oxdrive-daemon/   # Long-running service: mount, single SQLite writer, transfer
│   │                     # scheduler, Drive feeds, IPC server
│   ├── oxdrive-cli/      # Thin CLI client (`oxdrive`) + setup/auth/probe commands
│   └── oxdrive-ui/       # Phase 5: GPUI app for Linux & macOS
└── macos/                # Phase 5: Swift Replicated File Provider extension -> oxdrive-core
```

### Core Item Protocol (`oxdrive-core`)

Platform adapters (Linux FUSE3 and future macOS File Provider) interact with `oxdrive-core` through an item-centric interface:

- `list_children(item_id)`
- `get_item(item_id)`
- `fetch_content(item_id, content_version)`
- `commit_content(item_id, base_version, staged_blob)`
- `apply_namespace_op(op)`
- `enumerate_changes(local_anchor)`

All calls support cancellation and return explicit typed errors (`Conflict`, `Offline`, `PermissionDenied`, `NoSpace`, `NotFound`, `CrossScopeUnsupported`).

---

## 3. Opening, Editing & Write-Back Contract

### Regular Binary / Office / Text Files
- **Directory listing & `stat` (`lookup`, `getattr`, `readdir`):** Served strictly from SQLite metadata. Never downloads file bodies. Distinguishes unenumerated directories from known empty directories.
- **Open/read of an online-only file:** Triggers whole-file hydration into staging on first content demand (coalescing concurrent requests for the same `(item, version)`), verifies integrity, then publishes to the immutable cache. Failed downloads return an error—never 0 bytes.
- **Partial write / append / truncate:** Concurrent opens on the same inode share one coherent working file. Overwrites/appends hydrate base bytes first; `O_TRUNC` skips base download while retaining the base remote version for conflict detection.
- **Atomic safe-saves (rename-over-target):**
  Editors (Vim, VS Code, LibreOffice) write `.file.tmp`, `fsync`, and `rename` over `file.docx`.
  - Already-open handles to the old target continue reading the old inode; fresh opens see the replacement.
  - Because `oxdrive-core` tracks locally created staging objects vs. established remote Drive items (never relying on `*.tmp` filename heuristics), rename-over-target from a local staging item commits as a **content update to the existing target `remote_file_id`**, preserving sharing links, permissions, and Drive revision lineage.
- **Crash-safe commit order:**
  1. `fsync` staged working file.
  2. Atomic same-filesystem `rename` into immutable blob store.
  3. `fsync` blob parent directory.
  4. Commit generation, namespace mutation, blob reference, and upload intent in one SQLite WAL transaction.
- **Immutable generations:** Background uploads always read an immutable generation snapshot. If generation 7 finishes uploading while generation 8 is being edited, only generation 7 is acknowledged.
- **FUSE tuning for v1:** Keep FUSE kernel writeback cache **disabled** initially to avoid delayed writes and unexpected read-modify-write amplification on write-only opens. Use bounded transfer worker pools so slow downloads cannot starve metadata lookups or cancellations.

### Native Google Docs / Sheets / Slides
- **Default behavior:** Present as small read-only launchers (`.gdoc`, `.gsheet`, `.gslides`) opening `webViewLink` (via desktop handler and `oxdrive open <path>`).
- **Rationale:** Exporting a native Google Doc to `.docx` and re-importing via `files.update` *replaces* the document body, risking loss of comments/anchors, suggestions, formulas/formatting, and overwriting concurrent web collaborators.
- **Optional export workflow (later):** `oxdrive export <path>` writes an explicitly named `.docx`/`.xlsx`/`.pptx` working copy tracking `(source_item_id, format, source_version)`. Publishing defaults to creating a new Office file; replacing the native doc is only an explicit conflict-checked import action—never triggered automatically on save.

---

## 4. All-Scope Data Model (SQLite WAL)

Logical tables in `oxdrive-core`:

| Table | Responsibility |
|---|---|
| `accounts` | Authenticated Google accounts, email, root Drive ID, quota snapshot |
| `scopes` | Sync scopes per account: `my_drive`, `shared_drive:<drive_id>`, `shared_with_me` |
| `cursors` | Durable Changes API page token + bootstrap state (`crawling` / `active`) per scope |
| `items` | Stable `local_id` (UUID/u64), `account_id`, nullable `remote_file_id`, `drive_id`, `kind` (`file`/`folder`/`google_doc`/`shortcut`), `mime_type`, `raw_name`, `size`, `md5_checksum`, `remote_version`, `head_revision_id`, `web_view_link`, `trashed`, `modified_time`, `created_local_only`, capability flags (`can_download`, `can_edit`, `can_rename`, `can_trash`, `can_add_children`) |
| `parent_edges` | Observed physical Drive parent relationships `(child_local_id, parent_remote_id)` — allows unknown/inaccessible parents |
| `view_entries` | Synthetic root placements (`My Drive`, `Shared drives/<name>`, `Shared with me`) separate from physical parent edges |
| `scope_items` | Tracks which scopes observe an item so removing one visibility path does not prematurely purge an item still visible via another |
| `shortcut_targets` | `shortcut_local_id`, `target_remote_id`, `target_mime_type`, `target_resource_key` |
| `inodes` / `dirents` | Stable POSIX inode numbers (Linux VFS layer) + persisted disambiguated sibling display names (handling Drive duplicate names + macOS case/Unicode collisions deterministically) |
| `pin_rules` | Policy rules (`pinned` / `online_only` / `excluded`) scoped by `local_id`, `recursive` flag, `follow_shortcuts` (default `false`) |
| `blobs` | Content-addressed / generation-addressed local files (`blob_id`, `path`, `size`, `sha256`, `state`: `staging`/`cached`/`pinned`/`dirty`, `last_accessed`) |
| `generations` | Local content versions per `local_id` (`gen_num`, `blob_id`, `base_remote_version`, `base_head_revision`, `state`: `local_dirty`/`uploading`/`acked`/`conflict`) |
| `operations` | Durable outbound mutation queue (`op_id`, `op_type`, `local_id`, `depends_on`, `generation`, `pregenerated_remote_id`, `resumable_session_uri`, `attempts`, `next_retry_at`, `last_error`) |
| `local_changes` | Monotonic local sequence log (`seq`, `local_id`, `change_kind`, `payload`, `created_at`) driving both resumable IPC streams and macOS File Provider sync anchors |

---

## 5. Google Drive Synchronization Strategy

1. **Gap-free bootstrap:** Capture `changes.getStartPageToken` **before** crawling a scope, run paginated `files.list`, then replay `changes.list` from the captured token. Commit each page's updates + next page token in one SQLite transaction. A failed crawl never triggers mass deletion.
2. **Multi-feed architecture:**
   - **User feed:** One per account (`includeItemsFromAllDrives=true`, `supportsAllDrives=true`). Catches `My Drive`, Shared Drive membership changes, and direct non-member shares.
   - **Per-Shared-Drive feeds:** Discover memberships via `drives.list`; run a dedicated `changes.list(driveId=..., supportsAllDrives=true, includeItemsFromAllDrives=true)` cursor per member Shared Drive.
   - **`Shared with me` view:** Seeded and periodically reconciled via `files.list(q="sharedWithMe and trashed = false")`, refreshed between reconciliations via user-feed events.
3. **Removals & revocations:** A `removed` event withdraws that scope's `scope_items` row; only when no active visibility remains is clean local access withdrawn. Pending local edits are always preserved as recoverable conflicts/failures.
4. **Concurrency & retries:**
   - Use Drive `files.generateIds` for retryable creates without duplicate files.
   - Record `remote_version` + `head_revision_id` + `etag` and verify server-side preconditions (`If-Match` / revision check) in Phase 0 probes. Where server-side atomic compare-and-swap is unavailable on a given upload path, default to conservative conflict-copy creation so remote edits are never silently overwritten.
   - Reconcile lost-response resumable uploads by querying the upload session status before retrying.
5. **Cross-drive moves:** Return `EXDEV` in v1 rather than silently changing ownership/ACL semantics.

---

## 6. Linux & macOS Platform Strategy

- **Linux (Phases 1–4):**
  - `oxdrive-vfs` uses `fuser` (FUSE3) mounted at `~/GoogleDrive` (configurable).
  - User service managed via `systemd --user`.
  - Secrets stored via OS Secret Service (`keyring`).
- **macOS (Phase 5):**
  - **Primary target:** Thin Swift **Apple Replicated File Provider** (`NSFileProviderReplicatedExtension`) bridging to `oxdrive-core`.
    - Uses `local_changes.seq` as the File Provider sync anchor.
    - Exposes stable item identifiers + distinct metadata/content versions.
    - Lets macOS manage materialization/eviction (no competing LRU over OS-managed files).
  - **Optional power-user fallback:** FUSE-T / macFUSE can exercise `oxdrive-vfs` directly if a POSIX mount is explicitly desired.
  - Background daemon managed via `launchd`; secrets via macOS Keychain (`keyring`).
- **GPUI Desktop App (`oxdrive-ui`, Phase 5):**
  - Shared Linux & macOS UI built in `gpui` talking exclusively over `oxdrive-ipc`.
  - Features shaped by CLI usage: tray/menu bar status icon, live transfer activity feed, recursive selective-sync folder tree (`Pinned` vs `Online-Only` with local/remote sizes), conflict resolver, quota & settings.

---

## 7. Phased Implementation Roadmap

### Phase 0 — Contract Spikes & Foundation
- Initialize `oxstack/oxdrive` Cargo workspace (`core`, `vfs`, `ipc`, `daemon`, `cli`).
- Implement OAuth2 PKCE Desktop loopback auth + OS keychain storage (`oxdrive auth login|status|logout`).
- Implement async Google Drive v3 client (`about.get`, `files.list`, `files.get`, `files.create`, `files.update` with resumable uploads, `files.generateIds`, `drives.list`, `changes.*`).
- Implement the full all-scope SQLite schema + migrations in `oxdrive-core::db`.
- Build live & mock contract probes (`oxdrive probe smoke`, `oxdrive probe concurrency`, `oxdrive probe editor-save`) to document exact Drive v3 precondition (`If-Match`/resumable upload), pre-generated ID, and editor atomic-save behavior.
- **Exit criterion:** All workspace unit + mock Drive integration tests pass; live probes ready to verify Drive concurrency & OAuth behavior with a real account.

### Phase 1 — Read-Only Linux FUSE Mount
- Gap-free `My Drive` initial crawl + incremental `changes.list` poller.
- Read-only FUSE3 mount (`oxdrive-vfs`) with stable inodes and deterministic duplicate-name disambiguation.
- Whole-file on-demand hydration into staging + size-capped LRU cache.
- Read-only `.gdoc`/`.gsheet`/`.gslides` launchers + `oxdrive open`.
- Basic daemon IPC + `oxdrive status` / `oxdrive ls`.
- **Exit criterion:** `ls -R` downloads 0 file bodies; daemon restart resumes cursor cleanly; failed fetch returns an error (never an empty 0-byte file).

### Phase 2 — Offline Residency & Selective Sync (`pin`/`unpin`)
- Recursive `pin` / `unpin` rules in SQLite + bounded background hydration workers with progress & bandwidth throttling.
- Safe LRU eviction + disk-pressure (`ENOSPC`) checks.
- Resumable IPC event stream (`oxdrive watch` / `oxdrive activity`).
- **Exit criterion:** Pinned folders survive daemon restart and offline mode; unpinning respects overlapping pin rules and reclaims disk space safely.

### Phase 3 — Writable Linux MVP & Bidirectional Sync
- Writable FUSE3 ops: create, write, truncate, atomic rename-over-target (preserving Drive ID), rename/move, mkdir, trash (`trashed = true`).
- Crash-safe staging → immutable blob → SQLite generation commit pipeline.
- Resumable upload queue with pre-generated IDs, conflict detection, conflict copies, `oxdrive conflicts`, and `oxdrive sync --wait`.
- `systemd --user` service install (`oxdrive daemon install`).
- **Exit criterion:** Kill daemon mid-save and mid-upload with real editors (Vim, VS Code, LibreOffice): every `fsync`ed save is recoverable; ambiguous remote outcomes are reconciled or surfaced cleanly.

### Phase 4 — Shared Namespace
- Enable `Shared drives/` (per-drive Changes feeds), `Shared with me/` (query-backed view), and Drive shortcuts on the existing Phase 1 schema.
- Enforce per-operation Drive capabilities locally & reconcile server denials/revocations gracefully.
- **Exit criterion:** Direct non-member share, inaccessible-parent, revocation-during-edit, broken-shortcut, and cross-scope `EXDEV` tests pass without schema migration breakage.

### Phase 5 — macOS File Provider & GPUI Desktop App
- Build `oxdrive-ui` in GPUI (Linux & macOS) consuming `oxdrive-ipc`.
- Build Swift Replicated File Provider bridge for macOS over `oxdrive-core`.
- **Exit criterion:** Native Finder/desktop integration, extension restart recovery, selective-sync UI, and conflict resolution work end-to-end on both Linux and macOS.

---

## 8. Explicitly Deferred from v1

- Byte-range / sparse block caching (whole-file staging first for verifiable crash consistency)
- Cross-drive move emulation (`EXDEV` instead)
- POSIX hard links
- Distributed file locking
- Hosting live writable SQLite/database files directly inside the mount
- Automatic re-import of exported native Google Docs on local save
