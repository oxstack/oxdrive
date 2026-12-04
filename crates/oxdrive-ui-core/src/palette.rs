//! OX Arcade colour tokens, 6-step type scale, and live Omarchy `colors.toml` parser with
//! WCAG 4.5:1 contrast guard — shared across desktop (GPUI) and any future mobile/web clients.

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThemeSource {
    #[default]
    System,
    Dark,
    Light,
}

impl ThemeSource {
    pub fn label(self) -> &'static str {
        match self {
            ThemeSource::System => "System (Omarchy)",
            ThemeSource::Dark => "OX Arcade Dark",
            ThemeSource::Light => "OX Arcade Light",
        }
    }

    pub fn next(self) -> Self {
        match self {
            ThemeSource::System => ThemeSource::Dark,
            ThemeSource::Dark => ThemeSource::Light,
            ThemeSource::Light => ThemeSource::System,
        }
    }
}

/// The six type steps of the OX desktop scale (2 px grid at base 16 px).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Section labels, status chips, key hints (mono caps).
    Label,
    /// Secondary row text, timestamps, banners.
    Meta,
    /// Buttons, list titles, menus.
    Ui,
    /// Primary content and forms.
    Body,
    /// Pane and section titles.
    Title,
    /// Page headings.
    Display,
}

impl Step {
    pub const fn base_px(self) -> f32 {
        match self {
            Step::Label => 11.0,
            Step::Meta => 12.0,
            Step::Ui => 14.0,
            Step::Body => 16.0,
            Step::Title => 20.0,
            Step::Display => 26.0,
        }
    }

    pub fn scaled_px(self, text_base: u32) -> f32 {
        self.base_px() * (text_base as f32 / 16.0)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Palette {
    pub bg: u32,
    pub nav: u32,
    pub panel: u32,
    pub raised: u32,
    pub line: u32,
    pub line_strong: u32,
    pub fg: u32,
    pub muted: u32,
    pub accent: u32,
    pub accent_dim: u32,
    pub hover: u32,
    pub on_accent: u32,
    pub warning: u32,
    pub success: u32,
    pub error: u32,
    pub light: bool,
    pub motion: bool,
    pub text_base: u32,
}

impl Default for Palette {
    fn default() -> Self {
        Self::house(false)
    }
}

impl Palette {
    /// OX Arcade house palette (indigo + periwinkle dark, clean cool light).
    pub fn house(light: bool) -> Self {
        if light {
            Self {
                bg: 0xf5f5fa,
                nav: 0xffffff,
                panel: 0xeceef8,
                raised: 0xe3e6f4,
                line: 0xa9b0c7,
                line_strong: 0x6875a6,
                fg: 0x191d32,
                muted: 0x47516d,
                accent: 0x465d9c,
                accent_dim: 0x2f4274,
                hover: 0xe3e6f4,
                on_accent: 0xffffff,
                warning: 0x935119,
                success: 0x216747,
                error: 0xa82f35,
                light: true,
                motion: true,
                text_base: 16,
            }
        } else {
            Self {
                bg: 0x191a29,
                nav: 0x12131f,
                panel: 0x222538,
                raised: 0x2d3149,
                line: 0x3d415a,
                line_strong: 0x494c6c,
                fg: 0xf0eff8,
                muted: 0xb4b7ce,
                accent: 0xa6b9ff,
                accent_dim: 0x6b81c8,
                hover: 0x2d3149,
                on_accent: 0x12131f,
                warning: 0xf3bc80,
                success: 0x92d9bc,
                error: 0xf3a598,
                light: false,
                motion: true,
                text_base: 16,
            }
        }
    }

    /// Quietest text tier for section labels, ages, and hints.
    pub fn quiet(self) -> u32 {
        mix(self.muted, self.nav, 34)
    }

    /// Calm raised surface for quiet controls on the nav rail or panel.
    pub fn surface(self) -> u32 {
        mix(self.nav, self.fg, 7)
    }

    /// Parses an Omarchy `colors.toml` theme file into a contrast-guarded `Palette`.
    pub fn parse_omarchy_toml(text: &str) -> Option<Self> {
        let value: toml::Value = toml::from_str(text).ok()?;
        let table = value.as_table()?;
        let color = |key: &str| table.get(key)?.as_str().and_then(parse_hex_color);

        let bg = color("background")?;
        let fg = color("foreground")?;
        let accent = color("accent").or_else(|| color("color4")).unwrap_or(fg);
        let light = match table.get("mode").and_then(|m| m.as_str()) {
            Some("light") => true,
            Some("dark") => false,
            _ => lightness(bg) > 0.45,
        };
        let house = Self::house(light);
        let nav = color("dark_background").unwrap_or_else(|| mix(bg, 0, 7));
        let panel = color("lighter_background").unwrap_or_else(|| mix(bg, fg, 8));
        let line = clamp_line(
            color("muted")
                .or_else(|| color("color8"))
                .unwrap_or_else(|| mix(bg, fg, 22)),
            bg,
            fg,
        );
        let muted = nudge_to_contrast(mix(bg, fg, 78), bg, fg).unwrap_or(house.muted);
        let hover = color("selection").unwrap_or_else(|| mix(bg, accent, 20));
        let on_accent = [0x101115, 0xffffff]
            .into_iter()
            .max_by(|a, b| contrast(*a, accent).total_cmp(&contrast(*b, accent)))
            .filter(|c| contrast(*c, accent) >= 4.5)
            .unwrap_or(house.on_accent);

        Some(Self {
            bg,
            nav,
            panel,
            raised: mix(panel, fg, 8),
            line,
            line_strong: mix(line, fg, 20),
            fg,
            muted,
            accent,
            accent_dim: mix(bg, accent, 60),
            hover,
            on_accent,
            warning: color("yellow")
                .or_else(|| color("color3"))
                .unwrap_or(house.warning),
            success: color("green")
                .or_else(|| color("color2"))
                .unwrap_or(house.success),
            error: color("red")
                .or_else(|| color("color1"))
                .unwrap_or(house.error),
            light,
            motion: true,
            text_base: 16,
        })
    }
}

pub fn mix(a: u32, b: u32, percent: u32) -> u32 {
    let pct = percent.min(100);
    let ch = |shift: u32| -> u32 {
        (((a >> shift) & 255) * (100 - pct) + ((b >> shift) & 255) * pct + 50) / 100
    };
    (ch(16) << 16) | (ch(8) << 8) | ch(0)
}

pub fn lightness(color: u32) -> f32 {
    let linear = |shift: u32| {
        let v = ((color >> shift) & 255u32) as f32 / 255.0;
        if v <= 0.04045 {
            v / 12.92
        } else {
            ((v + 0.055) / 1.055).powf(2.4)
        }
    };
    0.2126 * linear(16) + 0.7152 * linear(8) + 0.0722 * linear(0)
}

/// WCAG contrast ratio between two RGB colors.
pub fn contrast(a: u32, b: u32) -> f32 {
    let (x, y) = (lightness(a), lightness(b));
    (x.max(y) + 0.05) / (x.min(y) + 0.05)
}

fn nudge_to_contrast(color: u32, bg: u32, fg: u32) -> Option<u32> {
    let mut current = color;
    for _ in 0..12 {
        if contrast(current, bg) >= 4.5 {
            return Some(current);
        }
        current = mix(current, fg, 10);
    }
    None
}

fn clamp_line(line: u32, bg: u32, fg: u32) -> u32 {
    let span = lightness(fg) - lightness(bg);
    if span.abs() < f32::EPSILON {
        return line;
    }
    let t = (lightness(line) - lightness(bg)) / span;
    if t.abs() > 0.3 { mix(bg, fg, 30) } else { line }
}

fn parse_hex_color(value: &str) -> Option<u32> {
    let hex = value.strip_prefix('#')?;
    if !hex.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    match hex.len() {
        6 => u32::from_str_radix(hex, 16).ok(),
        3 => {
            let n = u32::from_str_radix(hex, 16).ok()?;
            Some((n >> 8) * 0x110000 + ((n >> 4) & 15) * 0x1100 + (n & 15) * 0x11)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn house_palettes_pass_wcag_text_contrast() {
        for light in [false, true] {
            let p = Palette::house(light);
            assert!(
                contrast(p.fg, p.bg) >= 7.0,
                "fg/bg contrast for light={light}"
            );
            assert!(
                contrast(p.muted, p.bg) >= 4.5,
                "muted/bg contrast for light={light}"
            );
            assert!(
                contrast(p.on_accent, p.accent) >= 4.5,
                "on_accent/accent contrast for light={light}"
            );
        }
    }

    #[test]
    fn omarchy_parser_clamps_loud_hairlines_and_falls_back_semantics() {
        let toml = r##"
            background = "#1a1b26"
            foreground = "#c0caf5"
            accent = "#7aa2f7"
            muted = "#ffffff"
            color2 = "#9ece6a"
        "##;
        let p = Palette::parse_omarchy_toml(toml).expect("valid omarchy toml");
        assert!(!p.light);
        assert_eq!(p.accent, 0x7aa2f7);
        assert_eq!(p.success, 0x9ece6a);
        // Missing red/yellow fall back to house semantic tokens rather than foreground.
        assert_eq!(p.error, Palette::house(false).error);
        assert_eq!(p.warning, Palette::house(false).warning);
        // Loud white muted color is clamped so borders stay subtle.
        assert_ne!(p.line, 0xffffff);
        assert!(contrast(p.muted, p.bg) >= 4.5);
    }
}
