//! Offline Folders pane: live search, scope filters, and expandable Drive tree with
//! one-click `Online` / `✓ Offline` toggles.

use gpui::{
    Context, FontWeight, InteractiveElement, IntoElement, ParentElement,
    StatefulInteractiveElement, Styled, div, px, rgb,
};
use gpui_component::input::Input;
use oxdrive_ipc::{EntryKind, PolicyState};
use oxdrive_ui_core::{FolderFilter, Palette, Step, UiAction, format_bytes, mix};

use crate::appearance::{LABEL_FONT, text_px};
use crate::kit::{
    CONTROL_RADIUS, ROW_HEIGHT, SPACE_M, SPACE_S, SPACE_XS, col, filter_pill, offline_toggle_pill,
    row, section_rule,
};
use crate::views::workbench::OxDriveWorkbench;

pub fn render_offline(
    wb: &OxDriveWorkbench,
    p: Palette,
    cx: &mut Context<OxDriveWorkbench>,
) -> impl IntoElement {
    let visible = wb.model.visible_tree_rows();

    let mut content = col()
        .w_full()
        .gap(px(SPACE_M))
        .child(section_rule(p, "OFFLINE FOLDERS"))
        .child(
            div()
                .w_full()
                .rounded(px(CONTROL_RADIUS))
                .child(Input::new(&wb.search_input)),
        );

    // Scope filter pills
    let mut filters = row().w_full().gap(px(6.0)).flex_wrap();
    for filter in FolderFilter::ALL {
        let active = wb.model.folder_filter == filter;
        filters = filters.child(filter_pill(
            p,
            ("scope-filter", filter as usize),
            filter.label(),
            active,
            cx.listener(move |this, _, _, cx| {
                this.model.folder_filter = filter;
                cx.notify();
            }),
        ));
    }
    content = content.child(filters);

    // Folder tree rows
    let mut list = col()
        .w_full()
        .rounded(px(CONTROL_RADIUS))
        .bg(rgb(p.panel))
        .border_1()
        .border_color(rgb(p.line));

    if visible.is_empty() {
        list = list.child(
            div()
                .w_full()
                .p(px(24.0))
                .text_size(text_px(p, Step::Meta))
                .text_color(rgb(p.muted))
                .child(if wb.model.search_query.trim().is_empty() {
                    "No items loaded yet — expand folders or wait for initial sync."
                } else {
                    "No matching folders or files in loaded directories."
                }),
        );
    } else {
        for (idx, item) in visible.into_iter().enumerate() {
            let entry = item.entry;
            let is_dir = matches!(entry.kind, EntryKind::Folder);
            let indent = (item.depth as f32) * 18.0;
            let caret = if !is_dir {
                " "
            } else if item.loading {
                "…"
            } else if item.expanded {
                "▾"
            } else {
                "▸"
            };
            let kind_glyph = match entry.kind {
                EntryKind::Folder => "▣",
                EntryKind::File => "▪",
                EntryKind::GoogleDoc => "◈",
                EntryKind::Shortcut => "↪",
            };
            let kind_color = match entry.kind {
                EntryKind::Folder => p.accent,
                EntryKind::GoogleDoc => p.warning,
                EntryKind::Shortcut => p.muted,
                EntryKind::File => {
                    if entry.hydrated {
                        p.success
                    } else {
                        p.muted
                    }
                }
            };
            let path_for_expand = entry.path.clone();
            let path_for_toggle = entry.path.clone();
            let is_direct_pinned = entry.direct_pinned;
            let is_inherited_pin = !is_direct_pinned && entry.policy == PolicyState::Pinned;
            let hover_bg = p.hover;

            let left_side = row()
                .id(("tree-expand", idx))
                .flex_1()
                .min_w_0()
                .h_full()
                .pl(px(SPACE_M + indent))
                .gap(px(SPACE_S))
                .cursor_pointer()
                .on_click(cx.listener(move |this, _, _, cx| {
                    if is_dir {
                        if this.model.toggle_expand(&path_for_expand) {
                            this.dispatch(UiAction::ListChildren {
                                path: path_for_expand.clone(),
                            });
                        }
                        cx.notify();
                    } else {
                        let local = crate::platform::mount_path_for_virtual(
                            &this.mount_path(),
                            &path_for_expand,
                        );
                        this.open_local_path(&local.to_string_lossy(), cx);
                    }
                }))
                .child(
                    div()
                        .w(px(12.0))
                        .font_family(LABEL_FONT)
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(p.muted))
                        .child(caret),
                )
                .child(
                    div()
                        .font_family(LABEL_FONT)
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(kind_color))
                        .child(kind_glyph),
                )
                .child(
                    div()
                        .text_size(text_px(p, Step::Ui))
                        .font_weight(if is_dir {
                            FontWeight::MEDIUM
                        } else {
                            FontWeight::NORMAL
                        })
                        .text_color(rgb(p.fg))
                        .child(entry.name.clone()),
                );

            let mut right_side = row().pr(px(SPACE_M)).gap(px(SPACE_S));
            if entry.has_conflict {
                right_side = right_side.child(
                    div()
                        .px(px(6.0))
                        .py(px(2.0))
                        .rounded(px(3.0))
                        .bg(rgb(mix(p.bg, p.warning, 18)))
                        .font_family(LABEL_FONT)
                        .text_size(text_px(p, Step::Label))
                        .text_color(rgb(p.warning))
                        .child("CONFLICT"),
                );
            }
            if !is_dir && entry.size > 0 {
                right_side = right_side.child(
                    div()
                        .font_family(LABEL_FONT)
                        .text_size(text_px(p, Step::Meta))
                        .text_color(rgb(p.muted))
                        .child(format_bytes(entry.size)),
                );
            }
            right_side = right_side.child(offline_toggle_pill(
                p,
                ("pin-toggle", idx),
                is_direct_pinned,
                is_inherited_pin,
                cx.listener(move |this, _, _, _| {
                    if is_direct_pinned {
                        this.dispatch(UiAction::Unpin {
                            path: path_for_toggle.clone(),
                            reclaim: true,
                        });
                    } else {
                        this.dispatch(UiAction::Pin {
                            path: path_for_toggle.clone(),
                            recursive: is_dir,
                        });
                    }
                }),
            ));

            let mut row_el = row()
                .w_full()
                .h(px(ROW_HEIGHT))
                .justify_between()
                .hover(move |s| s.bg(rgb(hover_bg)))
                .child(left_side)
                .child(right_side);

            if idx > 0 {
                row_el = row_el.border_t_1().border_color(rgb(p.line));
            }
            list = list.child(row_el);
        }
    }

    content.child(list).child(
        div()
            .px(px(SPACE_XS))
            .text_size(text_px(p, Step::Meta))
            .text_color(rgb(p.quiet()))
            .child("Tip: Click a folder to expand, or toggle Online / Offline to keep a folder synced on this device."),
    )
}
