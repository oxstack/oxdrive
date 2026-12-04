//! Shared OX Arcade GPUI controls on the 4 px spacing grid:
//! - Primary key-cap button (2 px bottom bevel in `accent_dim`, at most 1 per screen)
//! - Quiet secondary & danger buttons
//! - Semantic status chip (dot + mono-caps label)
//! - OX section rule (accent dash + mono-caps label + hairline)
//! - Crisp flat progress bar and filter pills

use gpui::prelude::FluentBuilder;
use gpui::{
    App, ClickEvent, Div, ElementId, FontWeight, InteractiveElement, IntoElement, ParentElement,
    SharedString, StatefulInteractiveElement, Styled, Window, div, px, rgb,
};
use oxdrive_ui_core::{Palette, Step, SyncBadge, mix};

use crate::appearance::{LABEL_FONT, text_px};

pub const SPACE_XS: f32 = 4.0;
pub const SPACE_S: f32 = 8.0;
pub const SPACE_M: f32 = 12.0;
pub const SPACE_L: f32 = 16.0;
pub const CONTROL_RADIUS: f32 = 4.0;
pub const CARD_RADIUS: f32 = 6.0;
pub const CHIP_HEIGHT: f32 = 24.0;
pub const BUTTON_HEIGHT: f32 = 28.0;
pub const PRIMARY_HEIGHT: f32 = 32.0;
pub const ROW_HEIGHT: f32 = 36.0;

pub fn row() -> Div {
    div().flex().flex_row().items_center()
}

pub fn col() -> Div {
    div().flex().flex_col()
}

/// Crisp geometric pixel-style OX Drive emblem (recolours with any Omarchy theme).
pub fn ox_mark(p: Palette) -> impl IntoElement {
    div()
        .w(px(20.0))
        .h(px(20.0))
        .rounded(px(3.0))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line_strong))
        .flex()
        .items_center()
        .justify_center()
        .child(
            div()
                .w(px(10.0))
                .h(px(10.0))
                .rounded(px(2.0))
                .border_2()
                .border_color(rgb(p.accent))
                .flex()
                .items_center()
                .justify_center()
                .child(div().w(px(4.0)).h(px(4.0)).bg(rgb(p.success))),
        )
}

/// Signature OX primary key-cap button: accent fill with 2 px bottom bevel in `accent_dim`.
/// Restraint rule: at most one primary button per screen.
pub fn keycap_button(
    p: Palette,
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    enabled: bool,
    on_click: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
) -> impl IntoElement {
    let bg = if enabled { p.accent } else { p.raised };
    let fg = if enabled { p.on_accent } else { p.muted };
    let bevel = if enabled { p.accent_dim } else { p.line };
    let hover_bg = mix(p.accent, p.on_accent, 10);

    div()
        .id(id.into())
        .h(px(PRIMARY_HEIGHT))
        .px(px(SPACE_M))
        .rounded(px(CONTROL_RADIUS))
        .bg(rgb(bg))
        .border_b_2()
        .border_color(rgb(bevel))
        .flex()
        .items_center()
        .justify_center()
        .text_size(text_px(p, Step::Ui))
        .font_weight(FontWeight::SEMIBOLD)
        .text_color(rgb(fg))
        .when(enabled, |el| {
            el.cursor_pointer()
                .hover(move |s| s.bg(rgb(hover_bg)))
                .active(|s| s.pt(px(1.0)))
                .on_click(on_click)
        })
        .child(label.into())
}

/// Calm raised secondary button (no loud border, 28 px height).
pub fn quiet_button(
    p: Palette,
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    enabled: bool,
    on_click: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
) -> impl IntoElement {
    let hover_bg = p.hover;
    div()
        .id(id.into())
        .h(px(BUTTON_HEIGHT))
        .px(px(10.0))
        .rounded(px(CONTROL_RADIUS))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line))
        .flex()
        .items_center()
        .justify_center()
        .text_size(text_px(p, Step::Meta))
        .font_weight(FontWeight::MEDIUM)
        .text_color(rgb(if enabled { p.fg } else { p.muted }))
        .when(enabled, |el| {
            el.cursor_pointer()
                .hover(move |s| s.bg(rgb(hover_bg)))
                .on_click(on_click)
        })
        .child(label.into())
}

/// Semantic colour for `SyncBadge`.
pub fn badge_color(p: Palette, badge: SyncBadge) -> u32 {
    match badge {
        SyncBadge::Synced => p.success,
        SyncBadge::Syncing => p.accent,
        SyncBadge::Paused | SyncBadge::Attention => p.warning,
        SyncBadge::Offline => p.muted,
        SyncBadge::Error => p.error,
    }
}

/// Mono-caps status chip with semantic indicator dot.
pub fn status_chip(p: Palette, badge: SyncBadge) -> impl IntoElement {
    let color = badge_color(p, badge);
    let tint = mix(p.nav, color, 16);
    row()
        .h(px(CHIP_HEIGHT))
        .px(px(8.0))
        .gap(px(6.0))
        .rounded(px(CONTROL_RADIUS))
        .bg(rgb(tint))
        .border_1()
        .border_color(rgb(mix(p.line, color, 35)))
        .child(div().w(px(6.0)).h(px(6.0)).rounded(px(3.0)).bg(rgb(color)))
        .child(
            div()
                .font_family(LABEL_FONT)
                .text_size(text_px(p, Step::Label))
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(rgb(color))
                .child(badge.label()),
        )
}

/// OX section rule: short accent dash + mono-caps label + 1 px hairline.
pub fn section_rule(p: Palette, label: impl Into<SharedString>) -> impl IntoElement {
    row()
        .w_full()
        .gap(px(SPACE_S))
        .py(px(SPACE_XS))
        .child(div().w(px(12.0)).h(px(2.0)).bg(rgb(p.accent)))
        .child(
            div()
                .font_family(LABEL_FONT)
                .text_size(text_px(p, Step::Label))
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(rgb(p.muted))
                .child(label.into()),
        )
        .child(div().flex_1().h(px(1.0)).bg(rgb(p.line)))
}

/// Crisp 4 px flat progress bar (zero blur, clean pixel feel).
pub fn progress_bar(p: Palette, ratio: f32, fill_color: u32) -> impl IntoElement {
    let pct = (ratio.clamp(0.0, 1.0) * 100.0).round() as u32;
    div()
        .w_full()
        .h(px(5.0))
        .rounded(px(2.0))
        .bg(rgb(p.panel))
        .overflow_hidden()
        .child(
            div()
                .h_full()
                .w(gpui::relative(pct as f32 / 100.0))
                .bg(rgb(fill_color)),
        )
}

/// Compact 24 px scope filter pill.
pub fn filter_pill(
    p: Palette,
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    active: bool,
    on_click: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
) -> impl IntoElement {
    let bg = if active {
        mix(p.bg, p.accent, 22)
    } else {
        p.panel
    };
    let border = if active { p.accent } else { p.line };
    let fg = if active { p.accent } else { p.muted };
    let hover_bg = p.hover;

    div()
        .id(id.into())
        .h(px(CHIP_HEIGHT))
        .px(px(SPACE_S))
        .rounded(px(CONTROL_RADIUS))
        .bg(rgb(bg))
        .border_1()
        .border_color(rgb(border))
        .flex()
        .items_center()
        .cursor_pointer()
        .text_size(text_px(p, Step::Meta))
        .font_weight(if active {
            FontWeight::SEMIBOLD
        } else {
            FontWeight::NORMAL
        })
        .text_color(rgb(fg))
        .hover(move |s| s.bg(rgb(hover_bg)))
        .on_click(on_click)
        .child(label.into())
}

/// Compact pill toggle for `Online` vs `✓ Offline` on folder/file rows.
pub fn offline_toggle_pill(
    p: Palette,
    id: impl Into<ElementId>,
    pinned: bool,
    inherited: bool,
    on_click: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
) -> impl IntoElement {
    let (label, color, bg) = if pinned {
        ("✓ Offline", p.success, mix(p.bg, p.success, 16))
    } else if inherited {
        ("✓ Inherited", p.success, mix(p.bg, p.success, 10))
    } else {
        ("Online", p.muted, p.panel)
    };
    let border = if pinned || inherited {
        mix(p.line, p.success, 40)
    } else {
        p.line
    };
    let hover_bg = p.hover;

    div()
        .id(id.into())
        .h(px(CHIP_HEIGHT))
        .px(px(SPACE_S))
        .rounded(px(CONTROL_RADIUS))
        .bg(rgb(bg))
        .border_1()
        .border_color(rgb(border))
        .flex()
        .items_center()
        .cursor_pointer()
        .font_family(LABEL_FONT)
        .text_size(text_px(p, Step::Label))
        .font_weight(FontWeight::MEDIUM)
        .text_color(rgb(color))
        .hover(move |s| s.bg(rgb(hover_bg)))
        .on_click(on_click)
        .child(label)
}
