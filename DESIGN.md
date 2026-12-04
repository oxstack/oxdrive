# oxdrive Architecture & Implementation Plan

> Organization: `oxstack/oxdrive`
> Model: **Durable local replica + pluggable platform filesystem adapter**
> Revised 2026-12-04 after design review. Section 10 lists what changed and why.

---

## 1. Design Principles

1. **Saved locally vs. confirmed by Drive are distinct states.**
   An editor `fsync` makes bytes and upload intent durable on local disk immediately (even offline). Remote confirmation is asynchronous and inspectable via `oxdrive status` or awaited explicitly via `oxdrive sync --wait`.
2. **Core is platform-agnostic.**
   `oxdrive-core` owns item identities, versioned content, namespace mutations, durability, pin policies, and a replayable `local_changes` log. It contains **zero** POSIX file descriptors, FUSE flags, or Apple File Provider types.
3. **All scopes are designed for; tables are built when their phase needs them.**
   The model below accommodates `Shared drives`, `Shared with me`, and shortcuts, but a table is only created (by migration) in the phase that first reads or writes it. Migrations are cheap; speculative tables that no code exercises are wrong by the time they are used.
4. **CLI first, GPUI second over one IPC contract.**
   `oxdrive-daemon` exposes a user-private Unix domain socket with snapshot + resumable event streaming (`oxdrive-ipc`). Both `oxdrive-cli` and the future `oxdrive-ui` are thin clients over the same protocol.
5. **The invariants in Section 9 are the spec.**
   Sync correctness is proven against a simulated Drive with fault injection, not against HTTP mocks. A change that cannot be expressed as an invariant plus a simulator test is not done.
6. **Runnable end to end before broad.**
   Each phase starts with the thinnest slice that works against a real account, then widens.

---

## 2. Workspace Architecture

```text
oxstack/oxdrive/
├── crates/
│   ├── oxdrive-core/     # Auth (OAuth2 PKCE + keychain), Drive v3 client behind a trait,
│   │                     # SQLite replica, blob/staging store, sync engine, item protocol
│   ├── oxdrive-vfs/      # Linux FUSE3 adapter (`fuser`): open handles, dirents,
│   │                     # page-cache invalidation, POSIX -> core transactions
│   ├── oxdrive-ipc/      # Versioned Unix socket protocol (commands, status snapshots,
│   │                     # resumable event cursor)
│   ├── oxdrive-daemon/   # Long-running service: mount, single SQLite writer, transfer
│   │                     # scheduler, Drive feeds, IPC server
│   ├── oxdrive-cli/      # Thin CLI client (`oxdrive`) + setup/auth/probe commands
│   └── oxdrive-ui/       # Phase 5: GPUI app
```

### Core Item Protocol (`oxdrive-core`)

Platform adapters interact with `oxdrive-core` through an item-centric interface:

- `list_children(item_id)`
- `get_item(item_id)`
- `fetch_content(item_id, content_version) -> ContentLease`
- `commit_content(item_id, base: ContentVersion, staged_blob)`
- `apply_namespace_op(op)`
- `enumerate_changes(local_anchor)`

Rules for this interface:

- **Metadata calls are synchronous.** `list_children`, `get_item`, and `enumerate_changes` are SQLite reads that take microseconds, and `fuser` callbacks are synchronous threads. Only `fetch_content` and other network-bound calls are async and cancellable.
- **`fetch_content` returns a lease, not a bare path.** The lease pins the blob against LRU eviction until dropped. A bare `PathBuf` races with eviction.
- **Content versions are opaque.** `ContentVersion` wraps `(head_revision_id, checksum)`; it is never the Drive `version` integer (see Section 5.4).
- **`LocalItemId` is an `i64`** allocated by SQLite (`AUTOINCREMENT`, never reused). It is the join key, the FUSE inode number, and the future File Provider item identifier. There is no separate inode table.
- Typed errors: `Conflict`, `Offline`, `PermissionDenied`, `NoSpace`, `NotFound`, `CrossScopeUnsupported`.

### IPC (`oxdrive-ipc`)

- Framing: newline-delimited JSON, one message per line.
- The first message on every connection is `Hello { protocol_version }`; the daemon rejects incompatible majors with a typed error.
- Two event classes, kept apart:
  - **Durable events** carry a `seq` from `local_changes` and are resumable with `after_seq` (state changes, conflicts, policy changes).
  - **Ephemeral events** (`TransferProgress`) have no `seq`, are never written to SQLite, and are dropped for disconnected clients.

---

## 3. Opening, Editing & Write-Back Contract

### Reads and hydration
- **Directory listing & `stat` (`lookup`, `getattr`, `readdir`):** Served strictly from SQLite metadata. Never downloads file bodies. Distinguishes unenumerated directories from known empty directories. Unhydrated files report `st_blocks = 0`.
- **Progressive whole-file hydration:** First content demand starts one sequential download per `(item, version)` into staging, shared by all concurrent readers. A `read(offset, len)` blocks only until the download frontier passes `offset + len`, so a header read on a large file returns in milliseconds while the rest continues. The blob is verified against Drive's `sha256Checksum` on completion and only then published to the immutable cache. A read beyond the frontier that would wait longer than a threshold may be served by a direct HTTP range request without caching. Failed downloads return an error, never 0 bytes or short data.
- **Hydration policy by caller:** Opening a folder in a file manager, or running a desktop indexer, must not download the Drive. The VFS resolves the calling process (`req.pid` → `/proc/<pid>/comm`) and applies a configurable deny-list (thumbnailers, `tracker-miner-fs`, `baloo_file`, `updatedb`, `rg`/`grep` style crawlers are candidates to evaluate). Denied callers get `EACCES` on content reads of online-only files; hydrated and pinned files are always readable. The exact list is derived from the Phase 0 op traces.
- **Remote change while cached:** When the Changes feed replaces a cached item's content, the VFS invalidates the kernel page cache for that inode (`notify_inval_inode`).

### Writes
- **Working file:** Concurrent opens on the same item share one coherent working file. Overwrites/appends hydrate base bytes first; `O_TRUNC` skips the base download while retaining the base `ContentVersion` for conflict detection.
- **`fsync` semantics:** `fsync` makes the working file and a `dirty` marker row durable. It does **not** cut a generation, and it does not move the working file (open handles keep working).
- **Generation cut:** A generation is snapshotted when the file has been closed by all writers and quiet for the settle window (default 3 s; also forced by `oxdrive sync --wait`). The snapshot uses reflink (`FICLONE`) where the filesystem supports it, a copy otherwise.
- **Crash-safe commit order for a generation:**
  1. `fsync` the snapshot.
  2. Atomic same-filesystem `rename` into the immutable blob store.
  3. `fsync` the blob parent directory.
  4. Commit generation, blob reference, and upload intent in one SQLite WAL transaction.
  On restart, a `dirty` marker without a generation means: snapshot the working file now.
- **Immutable generations:** Background uploads always read an immutable generation snapshot. If generation 7 finishes uploading while generation 8 is being edited, only generation 7 is acknowledged. Intermediate generations that were never uploaded may be skipped.

### Namespace settle window (safe-save handling)

Editors save in several different patterns, and none may cost the file its Drive ID, sharing links, or revision lineage:

| Pattern | Sequence |
|---|---|
| Rename-over-target (VS Code, many others) | write `.file.tmp`, `fsync`, `rename(.file.tmp → file)` |
| Backup-rename (Vim default) | `rename(file → file~)`, create new `file`, write, `unlink(file~)` |
| In-place | `open(O_TRUNC)`, write, close |
| Lock/swap files | create and delete `.~lock.file#`, `.file.swp`, `4913` |

Per-pattern detection does not scale. Instead, **namespace ops are local-immediate but remote-deferred**: the local view changes at once, while the outbound op waits in the queue for the settle window and is coalesced with its neighbours before anything is sent:

- An established item (has `remote_file_id`) leaving `(parent, name)` plus a local-only file arriving at the same `(parent, name)` within the window collapses into **one content update on the established item**. The displaced name (`file~`) becomes the local-only one.
- A local-only item created and removed within the window produces **no remote ops**.
- Rename chains collapse to their net effect.
- A small ignore list (lock and swap name patterns) keeps known ephemeral files local-only even if they outlive the window.

Identity is decided by item state (established vs. local-only), never by filename heuristics alone.

### FUSE tuning for v1
Keep the kernel writeback cache **disabled** initially. Use bounded transfer worker pools so slow downloads cannot starve metadata lookups or cancellations. The systemd unit must clean up a stale mount on start (`fusermount3 -u`) so a daemon crash does not leave "Transport endpoint is not connected".

### Native Google Docs / Sheets / Slides
- **Default behavior:** Present as small read-only launchers (`.gdoc`, `.gsheet`, `.gslides`) opening `webViewLink` (via desktop handler and `oxdrive open <path>`).
- **Rationale:** Exporting a native Google Doc to `.docx` and re-importing via `files.update` *replaces* the document body, risking loss of comments, suggestions, formulas/formatting, and overwriting concurrent web collaborators.
- **Optional export workflow (later):** `oxdrive export <path>` writes an explicitly named working copy tracking `(source_item_id, format, source_version)`. Publishing defaults to creating a new Office file; replacing the native doc is only an explicit conflict-checked import action.

---

## 4. Data Model (SQLite WAL)

Tables are created by migration in the phase listed. Nothing is created earlier.

| Phase | Table | Responsibility |
|---|---|---|
| 0 | `accounts` | Authenticated Google accounts, email (from `about.get`), root folder ID, quota snapshot |
| 1 | `cursors` | Durable Changes API page token + bootstrap state (`crawling` / `active`) per feed |
| 1 | `items` | `local_id INTEGER PRIMARY KEY AUTOINCREMENT`, `account_id`, nullable `remote_file_id`, nullable `parent_remote_id`, `drive_id`, `kind`, `mime_type`, `raw_name`, `size`, `md5_checksum`, `sha256_checksum`, `head_revision_id`, `remote_version`, `web_view_link`, `trashed`, `modified_time`, `created_local_only`, capability flags |
| 1 | `dirents` | Persisted disambiguated sibling display names (Drive duplicate names, `/` in names, later macOS case/Unicode collisions) |
| 1 | `blobs` | Local content files (`blob_id`, `path`, `size`, `sha256`, `state`: `staging`/`cached`/`pinned`/`dirty`, `last_accessed`) |
| 1 | `local_changes` | Monotonic local sequence log (`seq`, `local_id`, `change_kind`, `payload`, `created_at`) driving resumable IPC streams. Durable state changes only |
| 2 | `pin_rules` | Policy rules (`pinned` / `online_only` / `excluded`) by `local_id`, `recursive`, `follow_shortcuts` (default `false`) |
| 3 | `generations` | Local content versions per `local_id` (`gen_num`, `blob_id`, base `head_revision_id` + checksum, `state`: `local_dirty`/`uploading`/`acked`/`conflict`) |
| 3 | `operations` | Durable outbound mutation queue (`op_id`, `op_type`, `local_id`, `depends_on`, `generation`, `not_before` (settle window), `pregenerated_remote_id`, `resumable_session_uri`, `attempts`, `next_retry_at`, `last_error`) |
| 4 | `scopes`, `view_entries`, `scope_items`, `shortcut_targets` | Shared drive feeds, synthetic roots, multi-path visibility, shortcut resolution. Shape to be confirmed against real shared-drive data at the start of Phase 4 |

Notes:

- **No `parent_edges` table.** Drive items have exactly one parent (multi-parenting was removed in favour of shortcuts), so `items.parent_remote_id` is enough. `NULL` means the parent is unknown or inaccessible (typical for `Shared with me`).
- **No `inodes` table.** The inode number is `local_id`.
- `remote_version` is stored for diagnostics only; it never decides a conflict.

---

## 5. Google Drive Synchronization Strategy

1. **Gap-free bootstrap:** Capture `changes.getStartPageToken` **before** crawling, run a flat paginated `files.list` (not per-folder recursion) and build the tree from `parents`, then replay `changes.list` from the captured token. Commit each page's updates + next page token in one SQLite transaction. A failed crawl never triggers mass deletion.
2. **Multi-feed architecture (Phase 4, unchanged):** Google's guidance is that tracking everything visible to a user requires the user change log plus the change log of every shared drive the user is a member of; item events seen in the user log for shared-drive content must not be relied on.
   - **User feed:** One per account. Covers `My Drive`, shared drive membership changes, and items shared directly with a non-member.
   - **Per-shared-drive feeds:** Discover memberships via `drives.list`; one `changes.list(driveId=...)` cursor per member drive.
   - **`Shared with me` view:** Seeded and periodically reconciled via `files.list(q="sharedWithMe and trashed = false")`.
3. **Removals & revocations:** A `removed` event withdraws that scope's visibility; only when no visibility remains is clean local access withdrawn. Pending local edits are always preserved as recoverable conflicts.
4. **Concurrency without server-side compare-and-swap (confirmed empirically 2026-12-04 via `oxdrive probe concurrency`):**
   - **No CAS (confirmed live):** Real Drive v3 resumable uploads return **no `ETag` header** (`None`) and do **not** reject concurrent commits (`412` never occurred).
   - **Content identity is `head_revision_id` + checksum (confirmed live):** On a single content update in the live probe, Drive's `version` jumped `1 → 4` while `headRevisionId` advanced cleanly by one revision. `version` must never decide conflicts.
   - **Upload protocol (confirmed live):** (a) `files.get` immediately before upload; if `head_revision_id` differs from the generation's base, do not upload over it: create a conflict copy. (b) Upload. (c) After upload, `revisions.list`; our live probe confirmed all 3 revisions (base, concurrent writer, ours) are preserved and the interleaved revision is reliably detected. Download that interleaved revision as a conflict copy and surface it. Net effect: a concurrent remote edit is never silently lost, even without CAS.
   - **`files.generateIds` (confirmed live):** Pre-generated IDs are honored on resumable create (`honored = true`), making creates retryable without duplicates.
   - Reconcile lost-response resumable uploads by querying the upload session status before retrying.
5. **Cross-drive moves:** Return `EXDEV` in v1 rather than silently changing ownership/ACL semantics.

---

## 6. Platform Strategy

- **Linux (Phases 1–4):**
  - `oxdrive-vfs` uses `fuser` (FUSE3) mounted at `~/GoogleDrive` (configurable).
  - User service managed via `systemd --user`.
  - Secrets stored via OS Secret Service (`keyring`).
- **macOS (Phase 5 expansion, not a Phases 1–4 design driver):** Keep `oxdrive-core` free of POSIX/FUSE/Apple types (principle 2) so macOS expansion stays clean without slowing down Linux Phases 1–4. When entering Phase 5, choose between FUSE-T over `oxdrive-vfs` (fast path) and a native Swift Replicated File Provider extension (Finder badges, zero FUSE dependency) based on real Linux daemon learnings.
- **GPUI Desktop App (`oxdrive-ui`, Phase 5):** Cross-platform (Linux & macOS) UI built in `gpui`, talking exclusively over `oxdrive-ipc`. Tray status, live transfer feed, selective-sync folder tree, conflict resolver, quota & settings.

### OAuth setup (affects every user today)

- `https://www.googleapis.com/auth/drive` is a **restricted** scope. Public distribution requires Google verification and a security assessment. Until then users bring their own OAuth client ID (current behaviour).
- **Do not leave the consent screen in "Testing".** Refresh tokens issued to External/Testing apps expire after 7 days, which breaks a background daemon weekly. Supported setups: Workspace **Internal** user type, or External published to **In production** (unverified is fine for personal use, with a warning screen). `oxdrive auth login` should detect `invalid_grant` on refresh and print this explanation.
- Request only the `drive` scope. The account email comes from `about.get(fields=user)`; `userinfo.email` is unnecessary.

---

## 7. Phased Implementation Roadmap

### Phase 0 — Foundation & Op-Trace Spike
- Cargo workspace, OAuth2 PKCE loopback auth + keychain (`oxdrive auth login|status|logout`). *(done)*
- `DriveApi` trait with two implementations: the real HTTP client (read calls only for now: `about.get`, `files.list`, `files.get`, media download, `changes.*`) and `FakeDrive` (in-memory, deterministic, with a change feed).
- **Op-trace spike:** a logging passthrough `fuser` filesystem over a scratch directory. Run Vim, VS Code, LibreOffice, Nautilus, Dolphin, a thumbnailer, and an indexer against it; commit the recorded op sequences under `tests/traces/`. These decide the safe-save coalescing rules and the hydration deny-list, and become replay fixtures.
- CI: `cargo fmt --check`, `clippy -D warnings`, `cargo test`. Pinned toolchain.
- **Exit criterion:** `oxdrive auth login` works against a real account with a non-expiring refresh token; traces committed; CI green.

### Phase 1 — Read-Only Linux FUSE Mount
- **Slice first:** crawl `My Drive` into `items`, mount read-only, `ls` works. Then widen.
- Gap-free crawl + incremental `changes.list` poller.
- Stable inodes (`local_id`) and deterministic duplicate-name disambiguation.
- Progressive hydration into staging + size-capped LRU cache with leases; hydration policy by caller.
- Read-only `.gdoc`/`.gsheet`/`.gslides` launchers + `oxdrive open`.
- Basic daemon IPC + `oxdrive status` / `oxdrive ls`.
- **Exit criteria:** `ls -R` downloads 0 file bodies; browsing the mount in Nautilus and Dolphin with the desktop indexer running downloads 0 bytes; first read of a multi-GB file returns before the download completes; daemon restart resumes the cursor cleanly; failed fetch returns an error; simulator convergence test passes for the read path.

### Phase 2 — Offline Residency & Selective Sync (`pin`/`unpin`)
- Recursive `pin` / `unpin` rules + bounded background hydration workers with progress & bandwidth throttling.
- Safe LRU eviction + disk-pressure (`ENOSPC`) checks.
- Resumable IPC event stream (`oxdrive watch` / `oxdrive activity`).
- **Exit criterion:** Pinned folders survive daemon restart and offline mode; unpinning respects overlapping pin rules and reclaims disk space safely.

### Phase 3 — Writable Linux MVP & Bidirectional Sync
- **First:** live concurrency probe (`oxdrive probe concurrency`) to confirm the no-CAS assumption and the revision-based detection in Section 5.4.
- Add upload calls to `DriveApi` (`files.create`, `files.update` resumable, `files.generateIds`, `revisions.list`) and fault injection to `FakeDrive` (lost response, 5xx, 429, reordered and duplicated change events, concurrent remote writer).
- Writable FUSE3 ops: create, write, truncate, rename/move, mkdir, trash.
- Settle window + op coalescing, replay-tested against every committed editor trace.
- Dirty marker → generation snapshot → upload queue, conflict copies, `oxdrive conflicts`, `oxdrive sync --wait`.
- `systemd --user` service install (`oxdrive daemon install`).
- **Exit criteria:** every invariant in Section 9 holds under simulator fault injection and under kill-at-every-step crash tests; saving with Vim, VS Code, and LibreOffice preserves the Drive file ID and creates no stray remote files; kill daemon mid-save and mid-upload: every `fsync`ed save is recoverable.

### Phase 4 — Shared Namespace
- Validate the Phase 4 table shapes against real shared-drive and shared-with-me data, then migrate.
- Enable `Shared drives/` (per-drive feeds), `Shared with me/` (query-backed view), and shortcuts.
- Enforce per-operation Drive capabilities locally & reconcile server denials/revocations.
- **Exit criterion:** Direct non-member share, inaccessible-parent, revocation-during-edit, broken-shortcut, and cross-scope `EXDEV` tests pass.

### Phase 5 — GPUI Desktop App (Linux & macOS)
- Build `oxdrive-ui` in GPUI for Linux and macOS consuming `oxdrive-ipc`.
- Add macOS mount backend (FUSE-T over `oxdrive-vfs` or Replicated File Provider extension, decided at Phase 5 entry).
- **Exit criterion:** selective-sync UI and conflict resolution work end to end on Linux and macOS.

---

## 8. Explicitly Deferred from v1

- Persistent byte-range / sparse block caching (progressive whole-file hydration first)
- Cross-drive move emulation (`EXDEV` instead)
- POSIX hard links
- Distributed file locking
- Hosting live writable SQLite/database files directly inside the mount
- Automatic re-import of exported native Google Docs on local save
- macOS Replicated File Provider (decision deferred, Section 6)
- FUSE passthrough for hydrated files

---

## 9. Invariants & Test Strategy

These must hold after any sequence of local ops, remote ops, crashes, and network faults:

1. **No lost save.** Bytes acknowledged by `fsync` are eventually either the head revision on Drive, or present in a conflict copy, or still queued and visible in `oxdrive status`. Never silently dropped.
2. **No silent remote overwrite.** A remote revision we did not base on is never destroyed without a conflict copy being produced.
3. **Identity preservation.** An editor save of an established file never changes its `remote_file_id`.
4. **No stray remote files.** Editor temp, backup, lock, and swap files never appear on Drive.
5. **No phantom deletes.** A failed or partial crawl/poll never trashes or removes anything, locally or remotely.
6. **Convergence.** With no further input and the network up, local view and remote state become identical and the op queue drains.
7. **Read honesty.** A read returns correct bytes or an error; never zeros, never truncated data.
8. **No metadata-triggered downloads.** `readdir`/`stat`/`lookup` never fetch content.

How they are tested:

- **`FakeDrive` simulator** behind the `DriveApi` trait: deterministic, seeded, with fault injection. Property tests generate interleavings of local ops, remote ops, faults, and restarts, then assert the invariants. A failing seed is committed as a regression test.
- **Trace replay:** recorded editor/file-manager op sequences from Phase 0 run against the core and assert invariants 3, 4, and 8.
- **Crash tests:** failpoints at each step of the commit order and upload protocol; restart and assert invariant 1.
- **HTTP mocks (`wiremock`)** only for the thin real client: request shape, pagination, retry/backoff, resumable session handling.
- **Live probes** stay manual and opt-in (`oxdrive probe ...`); they document Drive behaviour, they are not CI.

---

## 10. Review Changes (2026-12-04)

| Change | Why |
|---|---|
| Schema built per phase by migration, not all up front | Unexercised tables are speculative; migrations are cheap |
| `parent_edges` dropped, `inodes` dropped, `LocalItemId` is `i64` | Drive items have one parent; one integer serves as key and inode |
| Settle window + op coalescing replaces the rename-over-target rule | Vim's default backup-rename save would have moved the Drive ID to `file~` and trashed it |
| Generation cut at close + quiet, `fsync` only writes a dirty marker | Renaming the working file on `fsync` breaks open handles and copies the file on every `fsync` |
| No-CAS assumption, conflict on revision/checksum, post-upload revision check | v3 has no `etag` field; `version` moves on non-content changes |
| Progressive hydration + caller-based hydration policy | Whole-file blocking hangs readers on large files; indexers and thumbnailers would download the Drive |
| `FakeDrive` simulator + invariants as the spec; op-trace spike in Phase 0 | HTTP mocks cannot find sync bugs; `probe editor-save` cannot run before a mount exists |
| macOS File Provider deferred | Duplicates Google's own client at high cost |
| OAuth setup documented, `userinfo.email` scope dropped | Testing-status refresh tokens expire in 7 days |
| Protocol: sync metadata calls, `ContentLease`, opaque `ContentVersion`, NDJSON + `Hello`, ephemeral progress events | Eviction race, false conflicts, undefined framing, progress spam in the durable log |
