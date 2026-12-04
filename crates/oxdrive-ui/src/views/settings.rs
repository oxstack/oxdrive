//! Settings pane: Appearance (System Omarchy / OX Arcade Dark / Light), Storage & Cache,
//! and Mount / Daemon info.

use gpui::{Context, FontWeight, IntoElement, ParentElement, Styled, div, px, rgb};
use oxdrive_ui_core::{Palette, Step, ThemeSource, UiAction, format_bytes};

use crate::appearance::{self, LABEL_FONT, text_px};
use crate::kit::{
    CARD_RADIUS, SPACE_L, SPACE_M, SPACE_S, SPACE_XS, col, filter_pill, progress_bar, quiet_button,
    row, section_rule,
};
use crate::updates::UpdateState;
use crate::views::workbench::OxDriveWorkbench;

pub fn render_settings(
    wb: &OxDriveWorkbench,
    p: Palette,
    cx: &mut Context<OxDriveWorkbench>,
) -> impl IntoElement {
    let active_source = appearance::source(cx);
    let storage = wb.model.storage.as_ref();
    let ratio = wb.model.cache_usage_ratio();

    let appearance_card = col()
        .w_full()
        .p(px(SPACE_L))
        .gap(px(SPACE_M))
        .rounded(px(CARD_RADIUS))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line))
        .child(
            col()
                .gap(px(SPACE_XS))
                .child(
                    div()
                        .text_size(text_px(p, Step::Ui))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(rgb(p.fg))
                        .child("Theme source"),
                )
                .child(
                    div()
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(p.muted))
                        .child("System follows your live Omarchy colors.toml with WCAG contrast protection."),
                ),
        )
        .child(
            row()
                .gap(px(SPACE_S))
                .flex_wrap()
                .children(
                    [ThemeSource::System, ThemeSource::Dark, ThemeSource::Light]
                        .into_iter()
                        .enumerate()
                        .map(|(i, src)| {
                            filter_pill(
                                p,
                                ("theme-src", i),
                                src.label(),
                                active_source == src,
                                cx.listener(move |_, _, _, cx| {
                                    appearance::set_source(src, cx);
                                }),
                            )
                        }),
                ),
        );

    let cache_text = match storage {
        Some(st) => format!(
            "{} cached of {} budget  ·  {} pinned offline  ·  {} hydrated files",
            format_bytes(st.cache_bytes),
            format_bytes(st.cache_limit_bytes),
            format_bytes(st.pinned_bytes),
            st.hydrated_files,
        ),
        None => "Waiting for daemon storage stats…".into(),
    };

    let storage_card = col()
        .w_full()
        .p(px(SPACE_L))
        .gap(px(SPACE_M))
        .rounded(px(CARD_RADIUS))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line))
        .child(
            div()
                .text_size(text_px(p, Step::Ui))
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(rgb(p.fg))
                .child("Local cache & offline storage"),
        )
        .child(progress_bar(
            p,
            ratio,
            if ratio > 0.85 { p.warning } else { p.accent },
        ))
        .child(
            div()
                .text_size(text_px(p, Step::Meta))
                .text_color(rgb(p.muted))
                .child(cache_text),
        )
        .child(row().gap(px(SPACE_S)).child(quiet_button(
            p,
            "settings-clean-cache",
            "Clean Evictable Cache",
            storage.is_some(),
            cx.listener(|this, _, _, _| {
                this.dispatch(UiAction::EvictCache);
            }),
        )));

    let notifications_card = col()
        .w_full()
        .p(px(SPACE_L))
        .gap(px(SPACE_S))
        .rounded(px(CARD_RADIUS))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line))
        .child(
            row()
                .w_full()
                .justify_between()
                .child(
                    col()
                        .gap(px(SPACE_XS))
                        .child(
                            div()
                                .text_size(text_px(p, Step::Ui))
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(rgb(p.fg))
                                .child("Desktop notifications"),
                        )
                        .child(
                            div()
                                .text_size(text_px(p, Step::Meta))
                                .text_color(rgb(p.muted))
                                .child(
                                    "Only notifies when you are needed (conflicts or sync errors).",
                                ),
                        ),
                )
                .child(filter_pill(
                    p,
                    "toggle-notifications",
                    if wb.notifications_enabled {
                        "✓ Enabled"
                    } else {
                        "Muted"
                    },
                    wb.notifications_enabled,
                    cx.listener(|this, _, _, cx| {
                        this.notifications_enabled = !this.notifications_enabled;
                        cx.notify();
                    }),
                )),
        );

    let service_card = col()
        .w_full()
        .p(px(SPACE_L))
        .gap(px(SPACE_S))
        .rounded(px(CARD_RADIUS))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line))
        .child(kv_row(p, "MOUNT PATH", &wb.mount_path()))
        .child(kv_row(
            p,
            "IPC SOCKET",
            &wb.socket_path.display().to_string(),
        ))
        .child(kv_row(
            p,
            "AUTO-START",
            if wb.setup.autostart_installed {
                "Installed (systemd --user)"
            } else {
                "Not installed"
            },
        ))
        .child(kv_row(
            p,
            "ARCHITECTURE",
            "oxdrive-ui (GPUI) → oxdrive-ui-core → oxdrive-ipc",
        ))
        .child(
            row()
                .pt(px(SPACE_XS))
                .gap(px(SPACE_S))
                .flex_wrap()
                .child(quiet_button(
                    p,
                    "settings-start-daemon",
                    "Start Daemon",
                    true,
                    cx.listener(|this, _, _, cx| {
                        this.start_daemon_now(cx);
                    }),
                ))
                .child(quiet_button(
                    p,
                    "settings-install-autostart",
                    "Install Auto-Start",
                    true,
                    cx.listener(|this, _, _, cx| {
                        this.install_autostart(cx);
                    }),
                ))
                .child(quiet_button(
                    p,
                    "settings-google-login",
                    "Sign In with Google",
                    true,
                    cx.listener(|this, _, _, cx| {
                        this.launch_google_login(cx);
                    }),
                )),
        );

    let update_status_text = match &wb.update_state {
        UpdateState::Idle => format!(
            "Current version v{} (Early Alpha)",
            env!("CARGO_PKG_VERSION")
        ),
        UpdateState::Checking => "Checking GitHub Releases…".into(),
        UpdateState::UpToDate => format!("v{} is up to date.", env!("CARGO_PKG_VERSION")),
        UpdateState::Available(info) => format!(
            "Update {} available (current v{}).",
            info.tag,
            env!("CARGO_PKG_VERSION")
        ),
        UpdateState::Installing => "Downloading, verifying SHA-256, and installing…".into(),
        UpdateState::Installed(tag) => {
            format!("Installed {tag}. Restart OXDrive to launch the new UI.")
        }
        UpdateState::Error(err) => format!("Update check error: {err}"),
    };
    let can_check = !matches!(
        wb.update_state,
        UpdateState::Checking | UpdateState::Installing
    );
    let can_install = matches!(wb.update_state, UpdateState::Available(_));

    let updates_card = col()
        .w_full()
        .p(px(SPACE_L))
        .gap(px(SPACE_S))
        .rounded(px(CARD_RADIUS))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line))
        .child(
            div()
                .text_size(text_px(p, Step::Ui))
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(rgb(p.fg))
                .child("Software updates"),
        )
        .child(
            div()
                .text_size(text_px(p, Step::Meta))
                .text_color(rgb(p.muted))
                .child(update_status_text),
        )
        .child(
            row()
                .pt(px(SPACE_XS))
                .gap(px(SPACE_S))
                .child(quiet_button(
                    p,
                    "settings-check-updates",
                    "Check for Updates",
                    can_check,
                    cx.listener(|this, _, _, cx| {
                        this.check_for_updates_now(cx);
                    }),
                ))
                .child(quiet_button(
                    p,
                    "settings-install-update",
                    "Install Update",
                    can_install,
                    cx.listener(|this, _, _, cx| {
                        this.install_update_now(cx);
                    }),
                )),
        );

    col()
        .w_full()
        .gap(px(SPACE_L))
        .child(section_rule(p, "APPEARANCE & ALERTS"))
        .child(appearance_card)
        .child(notifications_card)
        .child(section_rule(p, "STORAGE"))
        .child(storage_card)
        .child(section_rule(p, "UPDATES"))
        .child(updates_card)
        .child(section_rule(p, "DAEMON & SETUP"))
        .child(service_card)
}

fn kv_row(p: Palette, key: &'static str, value: &str) -> impl IntoElement {
    row()
        .w_full()
        .justify_between()
        .gap(px(SPACE_M))
        .child(
            div()
                .font_family(LABEL_FONT)
                .text_size(text_px(p, Step::Label))
                .text_color(rgb(p.muted))
                .child(key),
        )
        .child(
            div()
                .font_family(LABEL_FONT)
                .text_size(text_px(p, Step::Meta))
                .text_color(rgb(p.fg))
                .child(value.to_string()),
        )
}
