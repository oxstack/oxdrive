# OXDrive

**Early Alpha** — Local-first, Dropbox-style hybrid Google Drive filesystem & native desktop app for Linux (with macOS planned next).

> **Early Alpha Disclaimer:** OXDrive is experimental early-alpha software under active development. It mounts your Google Drive as a **writable** local filesystem by default (pass `--read-only` to `oxdrive-daemon` if you want a read-only mount first). The software is provided **"as is"**, without warranty of any kind — OX Stack and its contributors take no responsibility for data loss, sync conflicts, or unintended edits. Always keep independent backups of important data and test on a non-critical folder or test account first.

## Features

- **Hybrid FUSE3 Mount (`~/GoogleDrive`):** Browse your entire Drive (`My Drive`, `Shared drives`, `Shared with me`, and Drive shortcuts) without downloading everything up front.
- **Selective Offline Pins:** Pin folders to keep them permanently hydrated offline; unpinned files stay in a bounded LRU cache.
- **Safe Local-First Sync:** Settle-window upload coalescing, resumable streaming uploads, revision-based conflict detection (creates non-destructive conflict copies), and strict OS keyring credential storage (no plaintext token fallback).
- **Native GPUI Desktop App (`oxdrive-ui`):** Calm 2-pane workbench (auto-collapses to a compact quick deck on narrow windows) with live Omarchy theme syncing, Waybar/Omarchy bar JSON status (`oxdrive status --bar`), and built-in SHA-256 verified auto-updates (`oxdrive update`).

## Quickstart (Linux x86_64 & ARM64)

Install prebuilt, SHA-256 verified release binaries (`oxdrive`, `oxdrive-daemon`, `oxdrive-ui`) and the desktop launcher in one command:

```sh
# Latest stable release (v* tags)
curl -fsSL https://raw.githubusercontent.com/oxstack/oxdrive/main/install.sh | sh

# Rolling dev pre-release (automatically updated on every push to main)
curl -fsSL https://raw.githubusercontent.com/oxstack/oxdrive/main/install.sh | sh -s -- --dev
```

Requires `fuse3` (`libfuse3`) and a running OS keyring daemon (`gnome-keyring` / Secret Service). Pass `--enable-service` to also install and start the `systemd --user` background daemon (`... | sh -s -- --enable-service`), or run `./install.sh --from-source` inside a git checkout to compile locally with Rust.

Sign in with Google (official release binaries ship with OXDrive's built-in Early Alpha OAuth app; during Alpha, click **Advanced → Go to OXDrive** on Google's unverified-app screen, or configure your own Desktop client ID with `oxdrive auth configure`):

```bash
oxdrive auth login
oxdrive-ui
```

Running over SSH or from another device? `oxdrive auth login` also accepts pasting the redirected `127.0.0.1:.../callback?...` URL directly into the terminal.

To bring your own Google Cloud OAuth Desktop client instead:

```bash
oxdrive auth configure --client-id <YOUR_CLIENT_ID> --client-secret <YOUR_CLIENT_SECRET>
```

To mount read-only while testing:

```bash
oxdrive-daemon --read-only
```

## Updating

OXDrive checks GitHub Releases (`oxstack/oxdrive`) automatically in `oxdrive-ui`, or you can update from the terminal:

```bash
oxdrive update --check
oxdrive update         # latest stable v* release
oxdrive update --dev   # latest rolling dev pre-release from main
```

## Links & Legal

- Website: [oxstack.eu/oxdrive](https://oxstack.eu/oxdrive)
- Privacy Policy: [docs/privacy-policy.md](docs/privacy-policy.md) ([oxstack.eu/oxdrive/privacy](https://oxstack.eu/oxdrive/privacy))
- Terms of Service: [docs/terms-of-service.md](docs/terms-of-service.md) ([oxstack.eu/oxdrive/terms](https://oxstack.eu/oxdrive/terms))
- Architecture & Invariants: [DESIGN.md](DESIGN.md)
- Support & Bug Reports: [GitHub Issues](https://github.com/oxstack/oxdrive/issues) · [oxstack.eu/ox/support](https://oxstack.eu/ox/support)

## License

Licensed under the [MIT License](LICENSE).
