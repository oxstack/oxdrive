//! Home pane: calm status card, primary Open Drive Folder key-cap button, active transfer bars,
//! and recent durable activity feed.

use chrono::Utc;
use gpui::{
    Context, FontWeight, InteractiveElement, IntoElement, ParentElement,
    StatefulInteractiveElement, Styled, div, px, rgb,
};
use oxdrive_ipc::TransferDirection;
use oxdrive_ui_core::{
    ConnectionState, NavTab, Palette, Step, UiAction, format_bytes, format_percent,
    format_relative_time, mix,
};

use crate::appearance::{LABEL_FONT, text_px};
use crate::kit::{
    CARD_RADIUS, CONTROL_RADIUS, SPACE_L, SPACE_M, SPACE_S, SPACE_XS, col, keycap_button,
    progress_bar, quiet_button, row, section_rule, status_chip,
};
use crate::views::workbench::OxDriveWorkbench;

pub fn render_home(
    wb: &OxDriveWorkbench,
    p: Palette,
    cx: &mut Context<OxDriveWorkbench>,
) -> impl IntoElement {
    let now = Utc::now();
    let (badge, headline) = wb.model.sync_headline(now);
    let connected = matches!(wb.model.connection, ConnectionState::Connected);
    let paused = wb.model.is_paused();
    let mount_path = wb.mount_path();

    let mut content = col().w_full().gap(px(SPACE_L));

    // --- STATUS CARD ---
    let mut status_card = col()
        .w_full()
        .p(px(SPACE_L))
        .gap(px(SPACE_M))
        .rounded(px(CARD_RADIUS))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line))
        .child(
            row()
                .w_full()
                .justify_between()
                .gap(px(SPACE_S))
                .child(
                    col()
                        .gap(px(SPACE_XS))
                        .child(
                            div()
                                .text_size(text_px(p, Step::Title))
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(rgb(p.fg))
                                .child(headline),
                        )
                        .child(
                            div()
                                .text_size(text_px(p, Step::Meta))
                                .text_color(rgb(p.muted))
                                .child(format!(
                                    "{}{}",
                                    mount_path,
                                    wb.model
                                        .status
                                        .as_ref()
                                        .and_then(|s| s.account_email.as_deref())
                                        .map(|e| format!("  ·  {e}"))
                                        .unwrap_or_default()
                                )),
                        ),
                )
                .child(status_chip(p, badge)),
        );

    let actions = if connected {
        row()
            .w_full()
            .gap(px(SPACE_S))
            .flex_wrap()
            .child(keycap_button(
                p,
                "open-drive-folder",
                "Open Drive Folder",
                true,
                cx.listener(|this, _, _, cx| {
                    this.open_local_path(&this.mount_path(), cx);
                }),
            ))
            .child(quiet_button(
                p,
                "sync-now-btn",
                "Sync Now",
                true,
                cx.listener(|this, _, _, _| {
                    this.dispatch(UiAction::SyncNow);
                }),
            ))
            .child(quiet_button(
                p,
                "pause-toggle-btn",
                if paused { "Resume" } else { "Pause" },
                true,
                cx.listener(move |this, _, _, _| {
                    this.dispatch(UiAction::SetPaused { paused: !paused });
                }),
            ))
    } else {
        row()
            .w_full()
            .gap(px(SPACE_S))
            .flex_wrap()
            .child(keycap_button(
                p,
                "start-daemon-primary",
                "Start Background Sync",
                true,
                cx.listener(|this, _, _, cx| {
                    this.start_daemon_now(cx);
                }),
            ))
            .child(quiet_button(
                p,
                "retry-conn-btn",
                "Retry Connection",
                true,
                cx.listener(|this, _, _, _| {
                    this.dispatch(UiAction::RefreshAll);
                }),
            ))
    };

    status_card = status_card.child(actions);

    if let ConnectionState::Disconnected { .. } = &wb.model.connection {
        let setup = &wb.setup;
        let step_row = |done: bool, text: &'static str| {
            row()
                .gap(px(SPACE_S))
                .child(
                    div()
                        .font_family(LABEL_FONT)
                        .text_size(text_px(p, Step::Meta))
                        .font_weight(FontWeight::BOLD)
                        .text_color(rgb(if done { p.success } else { p.warning }))
                        .child(if done { "✓" } else { "○" }),
                )
                .child(
                    div()
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(if done { p.muted } else { p.fg }))
                        .child(text),
                )
        };

        status_card = status_card.child(
            col()
                .w_full()
                .p(px(SPACE_M))
                .gap(px(SPACE_S))
                .rounded(px(CONTROL_RADIUS))
                .bg(rgb(mix(p.bg, p.accent, 10)))
                .border_1()
                .border_color(rgb(p.line))
                .border_l_2()
                .border_color(rgb(p.accent))
                .child(
                    div()
                        .font_family(LABEL_FONT)
                        .text_size(text_px(p, Step::Label))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(rgb(p.accent))
                        .child("QUICK SETUP"),
                )
                .child(step_row(
                    setup.has_oauth_client_id,
                    "1. Google OAuth credentials configured",
                ))
                .child(step_row(
                    setup.autostart_installed,
                    "2. Background auto-start service installed",
                ))
                .child(step_row(
                    false,
                    "3. Start background daemon (connects automatically)",
                ))
                .child(
                    row()
                        .pt(px(SPACE_XS))
                        .gap(px(SPACE_S))
                        .flex_wrap()
                        .child(quiet_button(
                            p,
                            "setup-google-login",
                            "Sign In with Google",
                            true,
                            cx.listener(|this, _, _, cx| {
                                this.launch_google_login(cx);
                            }),
                        ))
                        .child(quiet_button(
                            p,
                            "setup-install-autostart",
                            if setup.autostart_installed {
                                "Reinstall Auto-Start"
                            } else {
                                "Enable Auto-Start"
                            },
                            true,
                            cx.listener(|this, _, _, cx| {
                                this.install_autostart(cx);
                            }),
                        ))
                        .child(quiet_button(
                            p,
                            "setup-open-config",
                            "Open Config",
                            true,
                            cx.listener(|this, _, _, cx| {
                                let cfg = this.setup.config_path.display().to_string();
                                this.open_local_path(&cfg, cx);
                            }),
                        )),
                ),
        );
    }

    content = content.child(status_card);

    // --- ACTIVE TRANSFERS (only visible while active) ---
    let transfers = wb.model.active_transfer_list();
    if !transfers.is_empty() {
        let mut section = col()
            .w_full()
            .gap(px(SPACE_S))
            .child(section_rule(p, format!("ACTIVE ({})", transfers.len())));

        for tr in transfers {
            let arrow = match tr.direction {
                TransferDirection::Upload => "↑",
                TransferDirection::Download => "↓",
            };
            let pct = format_percent(tr.bytes, tr.total);
            let ratio = pct.map(|v| v as f32 / 100.0).unwrap_or(0.35);
            let right_meta = match (pct, tr.total) {
                (Some(pc), Some(tot)) => {
                    format!(
                        "{pc}%  ·  {} / {}",
                        format_bytes(tr.bytes),
                        format_bytes(tot)
                    )
                }
                _ => format_bytes(tr.bytes),
            };
            section = section.child(
                col()
                    .w_full()
                    .p(px(SPACE_M))
                    .gap(px(6.0))
                    .rounded(px(CONTROL_RADIUS))
                    .bg(rgb(p.panel))
                    .border_1()
                    .border_color(rgb(p.line))
                    .child(
                        row()
                            .w_full()
                            .justify_between()
                            .gap(px(SPACE_S))
                            .child(
                                row()
                                    .gap(px(SPACE_S))
                                    .child(
                                        div()
                                            .font_family(LABEL_FONT)
                                            .text_color(rgb(p.accent))
                                            .child(arrow),
                                    )
                                    .child(
                                        div()
                                            .text_size(text_px(p, Step::Ui))
                                            .text_color(rgb(p.fg))
                                            .child(tr.label.clone()),
                                    ),
                            )
                            .child(
                                div()
                                    .font_family(LABEL_FONT)
                                    .text_size(text_px(p, Step::Meta))
                                    .text_color(rgb(p.muted))
                                    .child(right_meta),
                            ),
                    )
                    .child(progress_bar(p, ratio, p.accent)),
            );
        }
        content = content.child(section);
    }

    // --- RECENT ACTIVITY ---
    let mut activity_section = col()
        .w_full()
        .gap(px(SPACE_XS))
        .child(section_rule(p, "RECENT ACTIVITY"));

    if wb.model.activity.is_empty() {
        activity_section = activity_section.child(
            div()
                .w_full()
                .py(px(24.0))
                .px(px(SPACE_M))
                .rounded(px(CONTROL_RADIUS))
                .bg(rgb(p.panel))
                .border_1()
                .border_color(rgb(p.line))
                .text_size(text_px(p, Step::Meta))
                .text_color(rgb(p.muted))
                .child(if connected {
                    "Quiet for now — file saves, pins, and remote changes will appear here."
                } else {
                    "Connect to oxdrive-daemon to see live activity."
                }),
        );
    } else {
        for (idx, act) in wb.model.activity.iter().take(15).enumerate() {
            let (glyph, glyph_color) = if act.is_conflict {
                ("!", p.warning)
            } else if act.is_policy {
                ("★", p.accent)
            } else {
                ("✓", p.success)
            };
            let age = format_relative_time(act.timestamp, now);
            let is_conflict = act.is_conflict;
            let hover_bg = p.hover;

            let mut item_row = row()
                .id(("activity-row", idx))
                .w_full()
                .h(px(34.0))
                .px(px(SPACE_M))
                .rounded(px(CONTROL_RADIUS))
                .justify_between()
                .gap(px(SPACE_S))
                .hover(move |s| s.bg(rgb(hover_bg)))
                .child(
                    row()
                        .gap(px(SPACE_S))
                        .min_w_0()
                        .child(
                            div()
                                .font_family(LABEL_FONT)
                                .text_size(text_px(p, Step::Ui))
                                .font_weight(FontWeight::BOLD)
                                .text_color(rgb(glyph_color))
                                .child(glyph),
                        )
                        .child(
                            div()
                                .text_size(text_px(p, Step::Ui))
                                .text_color(rgb(p.fg))
                                .child(act.summary.clone()),
                        )
                        .child(
                            div()
                                .text_size(text_px(p, Step::Meta))
                                .text_color(rgb(p.muted))
                                .child(act.detail.clone()),
                        ),
                )
                .child(
                    div()
                        .font_family(LABEL_FONT)
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(p.quiet()))
                        .child(age),
                );

            if is_conflict {
                item_row = item_row
                    .cursor_pointer()
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.model.active_tab = NavTab::Conflicts;
                        cx.notify();
                    }));
            }
            activity_section = activity_section.child(item_row);
        }
    }

    content.child(activity_section)
}
