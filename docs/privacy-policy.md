# OXDrive Privacy Policy

**Effective date:** December 4, 2026  
**Publisher:** OX Stack (`oxstack.eu`)  
**Support:** [github.com/oxstack/oxdrive/issues](https://github.com/oxstack/oxdrive/issues) · [oxstack.eu/ox/support](https://oxstack.eu/ox/support)

## 1. Overview

OXDrive is an open-source, local-first Google Drive desktop client built by OX Stack. It mounts your Google Drive as a local filesystem and synchronizes files directly between your computer and Google's official Drive APIs.

**OX Stack does not operate any backend server, relay, analytics service, or telemetry endpoint for OXDrive.** All communication happens directly between your device and Google (plus optional GitHub Releases update checks against `api.github.com/repos/oxstack/oxdrive/releases/latest`).

## 2. Google User Data We Access

When you authorize OXDrive with Google OAuth 2.0, OXDrive requests the `https://www.googleapis.com/auth/drive` scope in order to:

- Read your Google Drive account email and storage quota (`about.get`) to display account status and enforce local cache limits.
- List and synchronize file and folder metadata across `My Drive`, `Shared drives`, `Shared with me`, and Drive shortcuts.
- Download file contents on demand (or for folders you explicitly pin for offline access) into your local cache.
- Upload your local file edits, new files, folder creations, renames, moves, and moves to Trash back to your Google Drive.
- Read file revisions (`revisions.list`) to detect concurrent remote edits and prevent accidental data loss via conflict copies.

## 3. How Your Data Is Stored and Used

- **Strictly local:** File metadata (SQLite replica), cached/pinned file blobs, and sync queues are stored exclusively on your own machine under your user profile directories (`~/.local/share/oxdrive`, `~/.cache/oxdrive`, `~/.config/oxdrive`).
- **Credentials:** OAuth access and refresh tokens are stored exclusively in your operating system's native secret store / keyring (never written to plaintext files, never uploaded to OX Stack, and never logged).
- **No sharing or selling:** OXDrive never transmits, shares, sells, or discloses your Google user data to OX Stack or any third party.
- **No advertising or AI training:** OXDrive does not use Google user data for advertising, profiling, or training AI/ML models.

## 4. Google API Services User Data Policy

OXDrive's use and transfer of information received from Google APIs adheres to the [Google API Services User Data Policy](https://developers.google.com/terms/api-services-user-data-policy), including the Limited Use requirements.

## 5. Data Retention and Deletion

Because all data is stored locally on your device:

- You can revoke OXDrive's access at any time from your [Google Account Permissions](https://myaccount.google.com/permissions) page or by running `oxdrive auth logout`.
- You can remove all local cached files, metadata, and configuration at any time by deleting `~/.local/share/oxdrive`, `~/.cache/oxdrive`, and `~/.config/oxdrive`.

## 6. Changes and Contact

Updates to this policy are published in the public `oxstack/oxdrive` repository and automatically synced to `oxstack.eu`. For questions or support requests, open an issue on the [oxstack/oxdrive issue tracker](https://github.com/oxstack/oxdrive/issues) or visit [oxstack.eu/ox/support](https://oxstack.eu/ox/support).
