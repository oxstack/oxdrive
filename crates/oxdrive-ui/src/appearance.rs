//! GPUI theme bridge for `oxdrive-ui`: applies `oxdrive_ui_core::Palette` onto
//! `gpui_component::Theme` and live-watches Omarchy `colors.toml` on Linux.

use gpui::{App, AppContext, Global, Pixels, Window, px, rgb};
use gpui_component::{Theme, ThemeMode};
use oxdrive_ui_core::{Palette, Step, ThemeSource, mix};

pub const LABEL_FONT: &str = "monospace";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ActiveTheme {
    pub source: ThemeSource,
    pub palette: Palette,
}

impl Global for ActiveTheme {}

pub fn palette(cx: &App) -> Palette {
    cx.global::<ActiveTheme>().palette
}

pub fn source(cx: &App) -> ThemeSource {
    cx.global::<ActiveTheme>().source
}

pub fn text_px(p: Palette, step: Step) -> Pixels {
    px(step.scaled_px(p.text_base))
}

fn system_light(cx: &App) -> bool {
    matches!(
        cx.window_appearance(),
        gpui::WindowAppearance::Light | gpui::WindowAppearance::VibrantLight
    )
}

fn resolve_palette(system_is_light: bool, source: ThemeSource) -> Palette {
    let light = match source {
        ThemeSource::Light => true,
        ThemeSource::Dark => false,
        ThemeSource::System => system_is_light,
    };
    let mut p = Palette::house(light);

    #[cfg(target_os = "linux")]
    if source == ThemeSource::System
        && let Some(files) = crate::platform::omarchy::ThemeFiles::discover()
    {
        for path in &files.colors {
            if std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() <= 65_536)
                && let Ok(text) = std::fs::read_to_string(path)
                && let Some(parsed) = Palette::parse_omarchy_toml(&text)
            {
                p = parsed;
                break;
            }
        }
        p.motion = !files.reduced_motion.is_file();
    }

    p
}

fn apply_palette(source: ThemeSource, p: Palette, cx: &mut App) {
    Theme::change(
        if p.light {
            ThemeMode::Light
        } else {
            ThemeMode::Dark
        },
        None,
        cx,
    );
    Theme::update(cx, |theme| {
        theme.font_size = px(p.text_base as f32);
        theme.mono_font_size = px(p.text_base.saturating_sub(2) as f32);
        let c = &mut theme.colors;
        c.background = rgb(p.bg).into();
        c.foreground = rgb(p.fg).into();
        c.border = rgb(p.line).into();
        c.input = c.border;
        c.muted = rgb(p.panel).into();
        c.muted_foreground = rgb(p.muted).into();
        c.primary = rgb(p.accent).into();
        c.primary_foreground = rgb(p.on_accent).into();
        c.link = c.primary;
        c.caret = c.primary;
        c.ring = c.primary;
        c.accent = rgb(p.hover).into();
        c.accent_foreground = c.foreground;
        c.selection = rgb(mix(p.bg, p.accent, 45)).into();
        c.popover = c.muted;
        c.popover_foreground = c.foreground;
        c.secondary = c.muted;
        c.secondary_foreground = c.foreground;
        c.scrollbar_thumb = c.border;
        c.button_primary = c.primary;
        c.button_primary_foreground = c.primary_foreground;
        c.button_primary_hover = rgb(mix(p.accent, p.on_accent, 12)).into();
        c.button_primary_active = rgb(mix(p.accent, p.on_accent, 20)).into();
        c.button_secondary = c.secondary;
        c.button_secondary_foreground = c.secondary_foreground;
        c.button_secondary_hover = c.accent;
        c.button_secondary_active = c.selection;
    });
    cx.set_global(ActiveTheme { source, palette: p });
    cx.refresh_windows();
}

pub fn set_source(source: ThemeSource, cx: &mut App) {
    let p = resolve_palette(system_light(cx), source);
    apply_palette(source, p, cx);
}

pub fn observe_window(window: &mut Window) {
    window
        .observe_window_appearance(|_, cx| {
            let src = source(cx);
            let next = resolve_palette(system_light(cx), src);
            if palette(cx) != next {
                apply_palette(src, next, cx);
            }
        })
        .detach();
}

pub fn init(cx: &mut App) {
    let initial_source = ThemeSource::System;
    let initial_palette = resolve_palette(system_light(cx), initial_source);
    apply_palette(initial_source, initial_palette, cx);

    #[cfg(target_os = "linux")]
    if let Some(files) = crate::platform::omarchy::ThemeFiles::discover() {
        let (wake, updates) = flume::bounded(1);
        cx.spawn(async move |cx| {
            loop {
                let f = files.clone();
                let signal = wake.clone();
                let watcher = cx
                    .background_spawn(async move {
                        f.watch(move || {
                            let _ = signal.try_send(());
                        })
                    })
                    .await;
                let (light, src) = cx.update(|cx| (system_light(cx), source(cx)));
                let next = cx
                    .background_spawn(async move { resolve_palette(light, src) })
                    .await;
                cx.update(|cx| {
                    if source(cx) == src && palette(cx) != next {
                        apply_palette(src, next, cx);
                    }
                });
                let Ok(_watcher) = watcher else {
                    break;
                };
                if updates.recv_async().await.is_err() {
                    break;
                }
            }
        })
        .detach();
    }
}
