#!/bin/sh
# Install OXDrive (CLI, FUSE3 daemon, and native GPUI desktop app) on Linux.
#
#   curl -fsSL https://raw.githubusercontent.com/oxstack/oxdrive/main/install.sh | sh
#   curl -fsSL https://raw.githubusercontent.com/oxstack/oxdrive/main/install.sh | sh -s -- --dev
#   curl -fsSL https://raw.githubusercontent.com/oxstack/oxdrive/main/install.sh | sh -s -- --enable-service
#
# Options (flags win over environment variables):
#   --stable                 Install the latest stable v* release (default)
#   --dev                    Install the rolling dev pre-release built from main
#   --enable-service         Install and start the systemd --user background daemon
#   --version TAG            Install a specific release tag (e.g. v0.1.0)
#   --from-source            Build and install from a local git checkout with cargo
#   --help                   Show this help
#
# Environment:
#   OXDRIVE_CHANNEL=stable|dev  Same as --stable / --dev
#   OXDRIVE_INSTALL_DIR=DIR     Install directory for binaries (default: $HOME/.local/bin)
#   OXDRIVE_BASE_URL=URL        Override release download base URL (for testing)
#
# Wrapped in main() and called on the last line so a truncated download never
# executes a partial script.

set -eu

REPOSITORY="oxstack/oxdrive"

bold=""
red=""
green=""
yellow=""
reset=""
work=""

setup_colours() {
    if [ -t 1 ] && [ -z "${NO_COLOR:-}" ] && [ "${TERM:-dumb}" != "dumb" ]; then
        bold="$(printf '\033[1m')"
        red="$(printf '\033[31m')"
        green="$(printf '\033[32m')"
        yellow="$(printf '\033[33m')"
        reset="$(printf '\033[0m')"
    fi
}

step() {
    printf '%s==>%s %s\n' "$bold" "$reset" "$*"
}

warn() {
    printf '%swarning:%s %s\n' "$yellow" "$reset" "$*" >&2
}

die() {
    printf '%serror:%s %s\n' "$red" "$reset" "$*" >&2
    exit 1
}

cleanup() {
    if [ -n "$work" ]; then
        rm -rf "$work"
    fi
}

usage() {
    cat <<'EOF'
Install OXDrive on Linux (x86_64 or ARM64).

Usage: install.sh [--stable|--dev] [--enable-service] [--version TAG] [--from-source]

  --stable          Install the latest stable v* release (default)
  --dev             Install the rolling dev pre-release built from main
  --enable-service  Install and start the systemd --user background daemon
  --version TAG     Install a specific GitHub Release tag (e.g. v0.1.0)
  --from-source     Build locally with cargo instead of downloading a release

Environment:
  OXDRIVE_CHANNEL=stable|dev  Same as --stable / --dev
  OXDRIVE_INSTALL_DIR=DIR     Install directory (default: $HOME/.local/bin)
EOF
}

detect_asset() {
    os="$(uname -s)"
    arch="$(uname -m)"
    case "$os" in
        Linux) os_part="linux" ;;
        Darwin)
            die "macOS support is planned for Phase 5b; prebuilt releases currently target Linux (x86_64 and ARM64)."
            ;;
        *)
            die "OXDrive currently supports Linux (x86_64 and ARM64); this system is ${os}."
            ;;
    esac
    case "$arch" in
        x86_64 | amd64) arch_part="x86_64" ;;
        aarch64 | arm64) arch_part="aarch64" ;;
        *)
            die "OXDrive prebuilt releases support x86_64 and aarch64; this machine is ${arch}."
            ;;
    esac
    asset="oxdrive-${os_part}-${arch_part}.tar.gz"
}

pick_tools() {
    if command -v curl >/dev/null 2>&1; then
        fetcher="curl"
    elif command -v wget >/dev/null 2>&1; then
        fetcher="wget"
    else
        die "install curl or wget, then run this installer again."
    fi
    if command -v sha256sum >/dev/null 2>&1; then
        hasher="sha256sum"
    elif command -v shasum >/dev/null 2>&1; then
        hasher="shasum"
    else
        die "install sha256sum or shasum to verify release checksums."
    fi
}

download() {
    url="$1"
    dest="$2"
    if [ "$fetcher" = "curl" ]; then
        curl -fsSL --retry 3 --retry-delay 1 -o "$dest" "$url"
    else
        wget -qO "$dest" "$url"
    fi
}

verify_sha256() {
    sums_file="$1"
    file_path="$2"
    file_name="$3"

    expected="$(awk -v name="$file_name" '{
        fname = $2;
        sub(/^\*/, "", fname);
        if (fname == name) { print tolower($1); exit }
    }' "$sums_file")"
    [ -n "$expected" ] || die "SHA256SUMS does not contain an entry for ${file_name}"

    if [ "$hasher" = "sha256sum" ]; then
        actual="$(sha256sum "$file_path" | awk '{print tolower($1)}')"
    else
        actual="$(shasum -a 256 "$file_path" | awk '{print tolower($1)}')"
    fi

    [ "$actual" = "$expected" ] || die "SHA-256 mismatch for ${file_name} (expected ${expected}, got ${actual})"
}

install_desktop_files() {
    pkg_dir="$1"
    data_dir="${XDG_DATA_HOME:-$HOME/.local/share}"
    app_dir="${data_dir}/applications"
    icon_dir="${data_dir}/icons/hicolor/scalable/apps"

    if [ -f "${pkg_dir}/dev.oxstack.oxdrive.desktop" ] && [ -f "${pkg_dir}/dev.oxstack.oxdrive.svg" ]; then
        step "Installing desktop entry and OXDrive icon..."
        mkdir -p "$app_dir" "$icon_dir"
        install -m 644 "${pkg_dir}/dev.oxstack.oxdrive.desktop" "${app_dir}/dev.oxstack.oxdrive.desktop"
        install -m 644 "${pkg_dir}/dev.oxstack.oxdrive.svg" "${icon_dir}/dev.oxstack.oxdrive.svg"
        if command -v update-desktop-database >/dev/null 2>&1; then
            update-desktop-database "$app_dir" >/dev/null 2>&1 || true
        fi
        if command -v gtk-update-icon-cache >/dev/null 2>&1; then
            gtk-update-icon-cache -q -t -f "${data_dir}/icons/hicolor" >/dev/null 2>&1 || true
        fi
    fi
}

install_from_source() {
    bin_dir="$1"
    repo_dir="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
    [ -f "${repo_dir}/Cargo.toml" ] || die "--from-source must be run from an oxdrive git checkout."
    step "Building oxdrive, oxdrive-daemon, and oxdrive-ui from source (release)..."
    cargo build --release --manifest-path "${repo_dir}/Cargo.toml" \
        -p oxdrive-cli -p oxdrive-daemon -p oxdrive-ui
    step "Installing binaries to ${bin_dir}..."
    mkdir -p "$bin_dir"
    install -m 755 "${repo_dir}/target/release/oxdrive" "${bin_dir}/oxdrive"
    install -m 755 "${repo_dir}/target/release/oxdrive-daemon" "${bin_dir}/oxdrive-daemon"
    install -m 755 "${repo_dir}/target/release/oxdrive-ui" "${bin_dir}/oxdrive-ui"
    install_desktop_files "${repo_dir}/packaging"
}

install_from_release() {
    bin_dir="$1"
    channel="$2"
    tag="$3"

    detect_asset
    pick_tools

    if [ -n "${OXDRIVE_BASE_URL:-}" ]; then
        base_url="${OXDRIVE_BASE_URL%/}"
    elif [ -n "$tag" ]; then
        base_url="https://github.com/${REPOSITORY}/releases/download/${tag}"
    elif [ "$channel" = "dev" ]; then
        base_url="https://github.com/${REPOSITORY}/releases/download/dev"
    else
        base_url="https://github.com/${REPOSITORY}/releases/latest/download"
    fi

    work="$(mktemp -d)"
    trap cleanup EXIT INT TERM

    step "Downloading ${asset} and SHA256SUMS..."
    download "${base_url}/SHA256SUMS" "${work}/SHA256SUMS" ||
        die "failed to download SHA256SUMS from ${base_url}"
    download "${base_url}/${asset}" "${work}/${asset}" ||
        die "failed to download ${asset} from ${base_url}"

    step "Verifying SHA-256 checksum..."
    verify_sha256 "${work}/SHA256SUMS" "${work}/${asset}" "$asset"

    mkdir -p "${work}/extract"
    tar -xzf "${work}/${asset}" -C "${work}/extract"

    step "Installing binaries to ${bin_dir}..."
    mkdir -p "$bin_dir"
    for bin in oxdrive oxdrive-daemon oxdrive-ui; do
        [ -f "${work}/extract/${bin}" ] || die "archive ${asset} is missing ${bin}"
        tmp="${bin_dir}/.${bin}.new"
        install -m 755 "${work}/extract/${bin}" "$tmp"
        mv -f "$tmp" "${bin_dir}/${bin}"
    done

    install_desktop_files "${work}/extract/packaging"
}

main() {
    setup_colours

    enable_service=0
    from_source=0
    channel="${OXDRIVE_CHANNEL:-stable}"
    version=""

    while [ "$#" -gt 0 ]; do
        case "$1" in
            --stable) channel="stable" ;;
            --dev) channel="dev" ;;
            --enable-service) enable_service=1 ;;
            --from-source) from_source=1 ;;
            --version)
                shift
                [ "$#" -gt 0 ] || die "--version requires a release tag (e.g. v0.1.0)"
                version="$1"
                ;;
            -h | --help)
                usage
                exit 0
                ;;
            *)
                die "unknown option: $1 (run with --help for usage)"
                ;;
        esac
        shift
    done

    case "$channel" in
        stable | dev) ;;
        *) die "unknown channel '${channel}' (expected 'stable' or 'dev')" ;;
    esac

    bin_dir="${OXDRIVE_INSTALL_DIR:-${XDG_BIN_HOME:-$HOME/.local/bin}}"

    if [ "$from_source" -eq 1 ]; then
        install_from_source "$bin_dir"
    else
        install_from_release "$bin_dir" "$channel" "$version"
    fi

    if [ "$enable_service" -eq 1 ]; then
        step "Installing and enabling systemd --user service..."
        "${bin_dir}/oxdrive" daemon install --enable
    fi

    case ":${PATH}:" in
        *":${bin_dir}:"*) ;;
        *) warn "${bin_dir} is not on your PATH. Add it to your shell profile." ;;
    esac

    printf '\n%sInstalled OXDrive!%s\n' "$green" "$reset"
    cat <<'EOF'
  - Sign in with Google:     oxdrive auth login
  - Launch desktop app:      oxdrive-ui   (or open "OXDrive" from your app launcher)
  - Enable auto-start:       oxdrive daemon install --enable
  - Check for updates later: oxdrive update
EOF
}

main "$@"
