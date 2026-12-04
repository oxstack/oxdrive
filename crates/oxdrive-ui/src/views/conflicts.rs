//! Conflicts pane: calm amber-ruled cards with plain-English reason, file metadata, and
//! 1-click Keep Both / Keep Mine / Keep Drive / Open Folder actions.

use chrono::Utc;
use gpui::{Context, FontWeight, IntoElement, ParentElement, Styled, div, px, rgb};
use oxdrive_ipc::ConflictStrategy;
use oxdrive_ui_core::{Palette, Step, UiAction, format_bytes, format_relative_time, mix};

use crate::appearance::{LABEL_FONT, text_px};
use crate::kit::{
    CARD_RADIUS, SPACE_L, SPACE_M, SPACE_S, SPACE_XS, col, keycap_button, quiet_button, row,
    section_rule,
};
use crate::views::workbench::OxDriveWorkbench;

pub fn render_conflicts(
    wb: &OxDriveWorkbench,
    p: Palette,
    cx: &mut Context<OxDriveWorkbench>,
) -> impl IntoElement {
    let now = Utc::now();
    let unresolved = wb.model.unresolved_conflicts();

    let mut content = col()
        .w_full()
        .gap(px(SPACE_M))
        .child(section_rule(p, format!("CONFLICTS ({})", unresolved.len())));

    if unresolved.is_empty() {
        return content.child(
            col()
                .w_full()
                .p(px(SPACE_L))
                .gap(px(SPACE_S))
                .rounded(px(CARD_RADIUS))
                .bg(rgb(p.panel))
                .border_1()
                .border_color(rgb(p.line))
                .child(
                    div()
                        .text_size(text_px(p, Step::Title))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(rgb(p.success))
                        .child("All clear — no sync conflicts"),
                )
                .child(
                    div()
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(p.muted))
                        .child("When the same file is edited locally and remotely at the same time, oxdrive keeps both copies safely and lists them here."),
                ),
        );
    }

    for (idx, c) in unresolved.into_iter().enumerate() {
        let id_both = c.conflict_id.clone();
        let path_for_open = c.path.clone();
        let age = format_relative_time(c.created_at, now);
        let size_meta = c
            .local_size
            .map(|sz| format!("{}  ·  ", format_bytes(sz)))
            .unwrap_or_default();

        let card = col()
            .w_full()
            .p(px(SPACE_L))
            .gap(px(SPACE_S))
            .rounded(px(CARD_RADIUS))
            .bg(rgb(p.panel))
            .border_1()
            .border_color(rgb(p.line))
            .border_l_2()
            .border_color(rgb(p.warning))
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
                                    .px(px(6.0))
                                    .py(px(2.0))
                                    .rounded(px(3.0))
                                    .bg(rgb(mix(p.bg, p.warning, 20)))
                                    .font_family(LABEL_FONT)
                                    .text_size(text_px(p, Step::Label))
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(rgb(p.warning))
                                    .child("REVIEW"),
                            )
                            .child(
                                div()
                                    .text_size(text_px(p, Step::Ui))
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(rgb(p.fg))
                                    .child(c.path.clone()),
                            ),
                    )
                    .child(
                        div()
                            .font_family(LABEL_FONT)
                            .text_size(text_px(p, Step::Meta))
                            .text_color(rgb(p.muted))
                            .child(format!("{size_meta}{age}")),
                    ),
            )
            .child(
                div()
                    .text_size(text_px(p, Step::Meta))
                    .text_color(rgb(p.muted))
                    .child(c.reason.clone()),
            )
            .child(
                row()
                    .pt(px(SPACE_XS))
                    .gap(px(SPACE_S))
                    .flex_wrap()
                    .child(keycap_button(
                        p,
                        ("conflict-keep-both", idx),
                        "Keep Both (Mark Resolved)",
                        true,
                        cx.listener(move |this, _, _, _| {
                            this.dispatch(UiAction::ResolveConflict {
                                conflict_id: id_both.clone(),
                                strategy: ConflictStrategy::KeepBoth,
                            });
                        }),
                    ))
                    .child(quiet_button(
                        p,
                        ("conflict-open", idx),
                        "Open Folder",
                        true,
                        cx.listener(move |this, _, _, cx| {
                            let full = crate::platform::mount_path_for_virtual(
                                &this.mount_path(),
                                &path_for_open,
                            );
                            let folder = full.parent().unwrap_or(&full);
                            this.open_local_path(&folder.to_string_lossy(), cx);
                        }),
                    )),
            );

        content = content.child(card);
    }

    content
}
