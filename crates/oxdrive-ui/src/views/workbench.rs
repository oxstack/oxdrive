//! Concept B — OX Workbench: calm 2-pane split (slim `nav` sidebar + workspace) that
//! automatically collapses into Concept A (compact Quick Deck) when viewport width < 640 px.

use std::path::PathBuf;

use chrono::Utc;
use gpui::prelude::FluentBuilder;
use gpui::{
    App, AppContext, Context, Entity, FontWeight, InteractiveElement, IntoElement, ParentElement,
    Render, StatefulInteractiveElement, Styled, Subscription, Window, div, px, rgb,
};
use gpui_component::input::{InputEvent, InputState};
use oxdrive_ui_core::{
    COMPACT_WIDTH_PX, NavTab, NoticeTone, Palette, Step, UiAction, UiModel, format_bytes, mix,
};

use crate::appearance::{self, LABEL_FONT, text_px};
use crate::kit::{
    CONTROL_RADIUS, SPACE_L, SPACE_M, SPACE_S, SPACE_XS, col, ox_mark, progress_bar, quiet_button,
    row, status_chip,
};
use crate::platform;
use crate::updates::{self, UpdateState};
use crate::views::{conflicts, home, offline, settings};
use crate::worker::{WorkerEvent, WorkerHandle, spawn_ipc_worker};

pub struct OxDriveWorkbench {
    pub model: UiModel,
    pub socket_path: PathBuf,
    pub search_input: Entity<InputState>,
    pub setup: platform::SetupStatus,
    pub notifications_enabled: bool,
    pub update_state: UpdateState,
    pub update_banner_dismissed: bool,
    worker: WorkerHandle,
    smoke_exit: bool,
    _search_sub: Subscription,
}

impl OxDriveWorkbench {
    pub fn new(
        socket_path: PathBuf,
        smoke_exit: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let (worker, event_rx) = spawn_ipc_worker(socket_path.clone());

        let search_input = cx
            .new(|cx| InputState::new(window, cx).placeholder("Search loaded folders and files…"));

        let search_sub = cx.subscribe(&search_input, |this, state, event: &InputEvent, cx| {
            if matches!(event, InputEvent::Change) {
                this.model.search_query = state.read(cx).value().to_string();
                cx.notify();
            }
        });

        // Drain live IPC events onto the GPUI entity without blocking the render thread.
        cx.spawn(async move |this, cx| {
            while let Ok(ev) = event_rx.recv_async().await {
                let updated = this.update(cx, |view, cx| {
                    view.handle_worker_event(ev);
                    cx.notify();
                });
                if updated.is_err() {
                    break;
                }
            }
        })
        .detach();

        // Background GitHub Releases update checker (skipped in `--smoke` mode).
        if !smoke_exit {
            let update_rx = updates::spawn_background_checker();
            cx.spawn(async move |this, cx| {
                while let Ok(state) = update_rx.recv_async().await {
                    let updated = this.update(cx, |view, cx| {
                        view.update_state = state;
                        view.update_banner_dismissed = false;
                        cx.notify();
                    });
                    if updated.is_err() {
                        break;
                    }
                }
            })
            .detach();
        }

        Self {
            model: UiModel::default(),
            socket_path,
            search_input,
            setup: platform::inspect_setup_status(),
            notifications_enabled: true,
            update_state: UpdateState::Idle,
            update_banner_dismissed: false,
            worker,
            smoke_exit,
            _search_sub: search_sub,
        }
    }

    pub fn dispatch(&self, action: UiAction) {
        self.worker.send(action);
    }

    pub fn start_daemon_now(&mut self, cx: &mut Context<Self>) {
        match platform::start_daemon() {
            Ok(msg) => {
                self.model.set_notice(NoticeTone::Success, msg);
                self.worker.send(UiAction::RefreshAll);
            }
            Err(err) => {
                self.model.set_notice(NoticeTone::Error, err);
            }
        }
        self.setup = platform::inspect_setup_status();
        cx.notify();
    }

    pub fn install_autostart(&mut self, cx: &mut Context<Self>) {
        match platform::install_autostart_service() {
            Ok(msg) => self.model.set_notice(NoticeTone::Success, msg),
            Err(err) => self.model.set_notice(NoticeTone::Error, err),
        }
        self.setup = platform::inspect_setup_status();
        cx.notify();
    }

    pub fn launch_google_login(&mut self, cx: &mut Context<Self>) {
        match platform::launch_google_login() {
            Ok(msg) => self.model.set_notice(NoticeTone::Info, msg),
            Err(err) => self.model.set_notice(NoticeTone::Error, err),
        }
        cx.notify();
    }

    pub fn check_for_updates_now(&mut self, cx: &mut Context<Self>) {
        if matches!(
            self.update_state,
            UpdateState::Checking | UpdateState::Installing
        ) {
            return;
        }
        self.update_state = UpdateState::Checking;
        cx.notify();

        let (tx, rx) = flume::bounded(1);
        std::thread::spawn(move || {
            let next = match updates::run_check_blocking() {
                Ok(Some(info)) => UpdateState::Available(info),
                Ok(None) => UpdateState::UpToDate,
                Err(err) => UpdateState::Error(err),
            };
            let _ = tx.send(next);
        });

        cx.spawn(async move |this, cx| {
            if let Ok(next) = rx.recv_async().await {
                let _ = this.update(cx, |view, cx| {
                    if matches!(next, UpdateState::Available(_)) {
                        view.update_banner_dismissed = false;
                    }
                    view.update_state = next;
                    cx.notify();
                });
            }
        })
        .detach();
    }

    pub fn install_update_now(&mut self, cx: &mut Context<Self>) {
        if matches!(self.update_state, UpdateState::Installing) {
            return;
        }
        self.update_state = UpdateState::Installing;
        cx.notify();

        let (tx, rx) = flume::bounded(1);
        std::thread::spawn(move || {
            let next = match updates::run_install_blocking() {
                Ok(tag) => UpdateState::Installed(tag),
                Err(err) => UpdateState::Error(err),
            };
            let _ = tx.send(next);
        });

        cx.spawn(async move |this, cx| {
            if let Ok(next) = rx.recv_async().await {
                let _ = this.update(cx, |view, cx| {
                    match &next {
                        UpdateState::Installed(tag) => {
                            view.model.set_notice(
                                NoticeTone::Success,
                                format!("Updated to {tag}. Restart OXDrive to use the new UI."),
                            );
                        }
                        UpdateState::Error(err) => {
                            view.model.set_notice(NoticeTone::Error, err.clone());
                        }
                        _ => {}
                    }
                    view.update_state = next;
                    cx.notify();
                });
            }
        })
        .detach();
    }

    pub fn mount_path(&self) -> String {
        self.model
            .status
            .as_ref()
            .map(|s| s.mount_path.clone())
            .unwrap_or_else(|| platform::default_mount_path().display().to_string())
    }

    pub fn open_local_path(&mut self, path: &str, cx: &mut Context<Self>) {
        if let Err(err) = platform::open_in_file_manager(std::path::Path::new(path)) {
            self.model.set_notice(NoticeTone::Error, err);
            cx.notify();
        }
    }

    fn handle_worker_event(&mut self, ev: WorkerEvent) {
        let now = Utc::now();
        match ev {
            WorkerEvent::Snapshot(snap) => {
                self.model.apply_status(snap.status, now);
                self.model.apply_storage(snap.storage);
                self.model.apply_pins(snap.pins);
                self.model.apply_conflicts(snap.conflicts);
                self.model.apply_children("/", snap.root_children);
                self.model.apply_recent_activity(snap.activity);
            }
            WorkerEvent::Children { path, entries } => {
                self.model.apply_children(&path, entries);
            }
            WorkerEvent::LiveFrame(frame) => {
                if self.notifications_enabled
                    && let oxdrive_ipc::ServerFrame::DurableEvent(ref ev) = frame
                {
                    match &ev.kind {
                        oxdrive_ipc::DurableEventKind::ConflictDetected {
                            path, reason, ..
                        } => {
                            platform::send_desktop_notification(
                                &format!("Sync conflict: {path}"),
                                reason,
                            );
                        }
                        oxdrive_ipc::DurableEventKind::SyncStateChanged {
                            state: oxdrive_ipc::SyncState::Error,
                        } => {
                            platform::send_desktop_notification(
                                "OXDrive sync error",
                                "Open OXDrive to review status and retry.",
                            );
                        }
                        _ => {}
                    }
                }
                if self.model.apply_server_frame(frame, now) {
                    self.worker.send(UiAction::RefreshAll);
                }
            }
            WorkerEvent::Notice { tone, message } => {
                self.model.set_notice(tone, message);
            }
            WorkerEvent::Disconnected { reason } => {
                self.model.apply_disconnected(reason);
            }
        }
    }

    fn render_sidebar(&self, p: Palette, cx: &mut Context<Self>) -> impl IntoElement {
        let now = Utc::now();
        let (badge, _) = self.model.sync_headline(now);
        let conflict_count = self.model.unresolved_conflict_count();
        let pin_count = self.model.pins.len();
        let ratio = self.model.cache_usage_ratio();

        let storage_summary = self
            .model
            .storage
            .as_ref()
            .map(|s| {
                format!(
                    "{} / {}",
                    format_bytes(s.cache_bytes),
                    format_bytes(s.cache_limit_bytes)
                )
            })
            .unwrap_or_else(|| "Cache —".into());

        let mut pinned_block = col().w_full().gap(px(2.0));
        if !self.model.pins.is_empty() {
            pinned_block = pinned_block.child(
                div()
                    .px(px(SPACE_M))
                    .pt(px(SPACE_M))
                    .pb(px(SPACE_XS))
                    .font_family(LABEL_FONT)
                    .text_size(text_px(p, Step::Label))
                    .text_color(rgb(p.quiet()))
                    .child("PINNED OFFLINE"),
            );
            for (idx, pin) in self.model.pins.iter().take(6).enumerate() {
                let path = pin.path.clone();
                let hover_bg = p.hover;
                pinned_block = pinned_block.child(
                    row()
                        .id(("sidebar-pin", idx))
                        .w_full()
                        .h(px(28.0))
                        .px(px(SPACE_M))
                        .gap(px(6.0))
                        .rounded(px(CONTROL_RADIUS))
                        .cursor_pointer()
                        .hover(move |s| s.bg(rgb(hover_bg)))
                        .on_click(cx.listener(move |this, _, _, cx| {
                            let full = platform::mount_path_for_virtual(&this.mount_path(), &path);
                            this.open_local_path(&full.to_string_lossy(), cx);
                        }))
                        .child(
                            div()
                                .font_family(LABEL_FONT)
                                .text_size(text_px(p, Step::Meta))
                                .text_color(rgb(p.success))
                                .child("★"),
                        )
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .text_size(text_px(p, Step::Meta))
                                .text_color(rgb(p.muted))
                                .child(pin.path.clone()),
                        ),
                );
            }
        }

        col()
            .w(px(216.0))
            .flex_shrink_0()
            .h_full()
            .bg(rgb(p.nav))
            .border_r_1()
            .border_color(rgb(p.line))
            .justify_between()
            .child(
                col()
                    .w_full()
                    .child(
                        // Brand header
                        col()
                            .w_full()
                            .p(px(SPACE_M))
                            .gap(px(SPACE_S))
                            .border_b_1()
                            .border_color(rgb(p.line))
                            .child(
                                row().gap(px(SPACE_S)).child(ox_mark(p)).child(
                                    div()
                                        .font_family(LABEL_FONT)
                                        .text_size(text_px(p, Step::Ui))
                                        .font_weight(FontWeight::BOLD)
                                        .text_color(rgb(p.fg))
                                        .child("OXDRIVE"),
                                ),
                            )
                            .child(status_chip(p, badge)),
                    )
                    .child(
                        // Primary navigation (3 simple destinations)
                        col()
                            .w_full()
                            .p(px(SPACE_S))
                            .gap(px(2.0))
                            .child(self.nav_row(p, NavTab::Home, None, false, cx))
                            .child(self.nav_row(
                                p,
                                NavTab::Offline,
                                (pin_count > 0).then_some(pin_count),
                                false,
                                cx,
                            ))
                            .child(self.nav_row(
                                p,
                                NavTab::Conflicts,
                                (conflict_count > 0).then_some(conflict_count),
                                conflict_count > 0,
                                cx,
                            )),
                    )
                    .child(pinned_block),
            )
            .child(
                // Footer: storage bar + Settings
                col()
                    .w_full()
                    .p(px(SPACE_M))
                    .gap(px(SPACE_S))
                    .border_t_1()
                    .border_color(rgb(p.line))
                    .child(
                        row()
                            .w_full()
                            .justify_between()
                            .child(
                                div()
                                    .font_family(LABEL_FONT)
                                    .text_size(text_px(p, Step::Label))
                                    .text_color(rgb(p.muted))
                                    .child(storage_summary),
                            )
                            .child(quiet_button(
                                p,
                                "sidebar-settings-btn",
                                "Settings",
                                true,
                                cx.listener(|this, _, _, cx| {
                                    this.model.active_tab = NavTab::Settings;
                                    cx.notify();
                                }),
                            )),
                    )
                    .child(progress_bar(
                        p,
                        ratio,
                        if ratio > 0.85 { p.warning } else { p.accent },
                    )),
            )
    }

    fn nav_row(
        &self,
        p: Palette,
        tab: NavTab,
        count: Option<usize>,
        is_alert: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let active = self.model.active_tab == tab;
        let bg = if active {
            mix(p.nav, p.accent, 18)
        } else {
            p.nav
        };
        let fg = if active { p.fg } else { p.muted };
        let hover_bg = p.hover;

        row()
            .id(("nav-tab", tab as usize))
            .w_full()
            .h(px(32.0))
            .px(px(10.0))
            .rounded(px(CONTROL_RADIUS))
            .bg(rgb(bg))
            .justify_between()
            .cursor_pointer()
            .hover(move |s| s.bg(rgb(hover_bg)))
            .on_click(cx.listener(move |this, _, _, cx| {
                this.model.active_tab = tab;
                cx.notify();
            }))
            .child(
                row()
                    .gap(px(SPACE_S))
                    .child(
                        div()
                            .w(px(3.0))
                            .h(px(14.0))
                            .rounded(px(1.5))
                            .when(active, |el| el.bg(rgb(p.accent))),
                    )
                    .child(
                        div()
                            .text_size(text_px(p, Step::Ui))
                            .font_weight(if active {
                                FontWeight::SEMIBOLD
                            } else {
                                FontWeight::NORMAL
                            })
                            .text_color(rgb(fg))
                            .child(tab.label()),
                    ),
            )
            .when_some(count, |el, n| {
                let badge_fg = if is_alert { p.warning } else { p.muted };
                let badge_bg = if is_alert {
                    mix(p.nav, p.warning, 22)
                } else {
                    p.panel
                };
                el.child(
                    div()
                        .px(px(6.0))
                        .py(px(1.0))
                        .rounded(px(3.0))
                        .bg(rgb(badge_bg))
                        .font_family(LABEL_FONT)
                        .text_size(text_px(p, Step::Label))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(rgb(badge_fg))
                        .child(n.to_string()),
                )
            })
    }

    /// Compact Concept A header + segmented tabs when window width < 640 px.
    fn render_compact_header(&self, p: Palette, cx: &mut Context<Self>) -> impl IntoElement {
        let now = Utc::now();
        let (badge, _) = self.model.sync_headline(now);
        let conflicts = self.model.unresolved_conflict_count();
        let pins = self.model.pins.len();

        let tabs = [
            (NavTab::Home, NavTab::Home.short_label().to_string()),
            (
                NavTab::Offline,
                if pins > 0 {
                    format!("Offline ({pins})")
                } else {
                    "Offline".into()
                },
            ),
            (
                NavTab::Conflicts,
                if conflicts > 0 {
                    format!("Conflicts ({conflicts})")
                } else {
                    "Conflicts".into()
                },
            ),
        ];

        col()
            .w_full()
            .bg(rgb(p.nav))
            .border_b_1()
            .border_color(rgb(p.line))
            .child(
                row()
                    .w_full()
                    .px(px(SPACE_M))
                    .py(px(SPACE_S))
                    .justify_between()
                    .child(
                        row()
                            .gap(px(SPACE_S))
                            .child(ox_mark(p))
                            .child(
                                div()
                                    .font_family(LABEL_FONT)
                                    .text_size(text_px(p, Step::Ui))
                                    .font_weight(FontWeight::BOLD)
                                    .text_color(rgb(p.fg))
                                    .child("OXDRIVE"),
                            )
                            .child(status_chip(p, badge)),
                    )
                    .child(quiet_button(
                        p,
                        "compact-settings-btn",
                        "⚙",
                        true,
                        cx.listener(|this, _, _, cx| {
                            this.model.active_tab = if this.model.active_tab == NavTab::Settings {
                                NavTab::Home
                            } else {
                                NavTab::Settings
                            };
                            cx.notify();
                        }),
                    )),
            )
            .child(
                row()
                    .w_full()
                    .px(px(SPACE_M))
                    .pb(px(SPACE_S))
                    .gap(px(6.0))
                    .children(tabs.into_iter().map(|(tab, label)| {
                        let active = self.model.active_tab == tab;
                        let bg = if active {
                            mix(p.nav, p.accent, 22)
                        } else {
                            p.panel
                        };
                        let border = if active { p.accent } else { p.line };
                        let fg = if active { p.accent } else { p.muted };
                        div()
                            .id(("compact-tab", tab as usize))
                            .flex_1()
                            .h(px(28.0))
                            .rounded(px(CONTROL_RADIUS))
                            .bg(rgb(bg))
                            .border_1()
                            .border_color(rgb(border))
                            .flex()
                            .items_center()
                            .justify_center()
                            .cursor_pointer()
                            .text_size(text_px(p, Step::Meta))
                            .font_weight(if active {
                                FontWeight::SEMIBOLD
                            } else {
                                FontWeight::NORMAL
                            })
                            .text_color(rgb(fg))
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.model.active_tab = tab;
                                cx.notify();
                            }))
                            .child(label)
                    })),
            )
    }

    fn render_update_banner(&self, p: Palette, cx: &mut Context<Self>) -> Option<impl IntoElement> {
        if self.update_banner_dismissed {
            return None;
        }
        let info = match &self.update_state {
            UpdateState::Available(info) => info,
            _ => return None,
        };
        let accent = p.accent;
        Some(
            row()
                .w_full()
                .mb(px(SPACE_M))
                .px(px(SPACE_M))
                .py(px(SPACE_S))
                .rounded(px(CONTROL_RADIUS))
                .bg(rgb(mix(p.bg, accent, 14)))
                .border_1()
                .border_color(rgb(mix(p.line, accent, 35)))
                .border_l_2()
                .border_color(rgb(accent))
                .justify_between()
                .gap(px(SPACE_S))
                .child(
                    div()
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(p.fg))
                        .child(format!(
                            "OXDrive {} is available (you are on v{}).",
                            info.tag,
                            env!("CARGO_PKG_VERSION")
                        )),
                )
                .child(
                    row()
                        .gap(px(SPACE_S))
                        .child(quiet_button(
                            p,
                            "install-update-banner",
                            "Install Update",
                            true,
                            cx.listener(|this, _, _, cx| {
                                this.install_update_now(cx);
                            }),
                        ))
                        .child(quiet_button(
                            p,
                            "dismiss-update-banner",
                            "Later",
                            true,
                            cx.listener(|this, _, _, cx| {
                                this.update_banner_dismissed = true;
                                cx.notify();
                            }),
                        )),
                ),
        )
    }

    fn render_notice(&self, p: Palette, cx: &mut Context<Self>) -> Option<impl IntoElement> {
        let notice = self.model.notice.as_ref()?;
        let accent = match notice.tone {
            NoticeTone::Info => p.accent,
            NoticeTone::Success => p.success,
            NoticeTone::Warning => p.warning,
            NoticeTone::Error => p.error,
        };
        Some(
            row()
                .w_full()
                .mb(px(SPACE_M))
                .px(px(SPACE_M))
                .py(px(SPACE_S))
                .rounded(px(CONTROL_RADIUS))
                .bg(rgb(mix(p.bg, accent, 14)))
                .border_1()
                .border_color(rgb(mix(p.line, accent, 35)))
                .border_l_2()
                .border_color(rgb(accent))
                .justify_between()
                .gap(px(SPACE_S))
                .child(
                    div()
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(p.fg))
                        .child(notice.message.clone()),
                )
                .child(quiet_button(
                    p,
                    "dismiss-notice",
                    "Dismiss",
                    true,
                    cx.listener(|this, _, _, cx| {
                        this.model.clear_notice();
                        cx.notify();
                    }),
                )),
        )
    }
}

impl Render for OxDriveWorkbench {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if self.smoke_exit {
            self.smoke_exit = false;
            cx.spawn(async move |_, cx| {
                cx.update(|cx: &mut App| cx.quit());
            })
            .detach();
        }

        let p = appearance::palette(cx);
        let compact = window.viewport_size().width < px(COMPACT_WIDTH_PX);

        let body = col()
            .id("workspace-scroll")
            .flex_1()
            .h_full()
            .min_w_0()
            .overflow_y_scroll()
            .p(px(SPACE_L))
            .when_some(self.render_update_banner(p, cx), |el, banner| {
                el.child(banner)
            })
            .when_some(self.render_notice(p, cx), |el, banner| el.child(banner))
            .child(match self.model.active_tab {
                NavTab::Home => home::render_home(self, p, cx).into_any_element(),
                NavTab::Offline => offline::render_offline(self, p, cx).into_any_element(),
                NavTab::Conflicts => conflicts::render_conflicts(self, p, cx).into_any_element(),
                NavTab::Settings => settings::render_settings(self, p, cx).into_any_element(),
            });

        if compact {
            col()
                .size_full()
                .bg(rgb(p.bg))
                .text_color(rgb(p.fg))
                .child(self.render_compact_header(p, cx))
                .child(body)
        } else {
            row()
                .size_full()
                .items_start()
                .bg(rgb(p.bg))
                .text_color(rgb(p.fg))
                .child(self.render_sidebar(p, cx))
                .child(body)
        }
    }
}
