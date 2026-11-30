//! Semantic 24-bit TrueColor theme system for the Athena terminal UI.
//!
//! Four curated themes share one [`Palette`] contract: a warm ink on a dark
//! vellum (or the reverse on the light plate), a *single* restrained mythic
//! accent, calm status colors, and two [`ratatui::symbols::border::Set`]
//! choices — the engraved outer frame and the sharper inner card border — so
//! the printed geometry shifts with the aesthetic. When the terminal cannot or
//! must not render TrueColor (`NO_COLOR` set or `TERM=dumb`), every palette
//! degrades to an ANSI-16 fallback that preserves the same semantic roles.

use std::env;

use ratatui::style::Color;
use ratatui::symbols::border::{DOUBLE, PLAIN, ROUNDED, Set};

pub const DEFAULT_THEME: &str = "athena-mythic";
pub const THEME_NAMES: &[&str] = &["athena-mythic", "parchment-light", "claude-dark", "kitty-mocha"];

/// Semantic color roles; every theme maps each role to a legible value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Palette {
    /// Primary ink (assistant text).
    pub ink: Color,
    /// Secondary ink (hints, palette footer, borders).
    pub muted: Color,
    /// The single mythic accent (status header, notices, emphasis).
    pub accent: Color,
    /// Elevated panel tint (block titles, card furniture).
    pub panel: Color,
    pub success: Color,
    pub warning: Color,
    pub error: Color,
    /// Dim reasoning summaries.
    pub thinking: Color,
    /// Echoed user prompts.
    pub user: Color,
    /// Tool cards and tool transcripts.
    pub tool: Color,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Theme {
    pub name: &'static str,
    pub palette: Palette,
    /// Border glyphs for the engraved outer frame / transcript rule.
    pub outer_border: Set,
    /// Border glyphs for inner cards (composer, approvals, inspector).
    pub card_border: Set,
    /// False when the palette degraded to the ANSI-16 fallback.
    pub truecolor: bool,
}

impl Theme {
    /// Resolve `name` against the current terminal color capability.
    pub fn resolve(name: &str) -> Self {
        Self::resolve_with(name, env::var_os("NO_COLOR").is_some(), env::var("TERM").ok().as_deref())
    }

    /// Pure resolver so tests (and embedders) never race on the process environment.
    pub fn resolve_with(name: &str, no_color: bool, term: Option<&str>) -> Self {
        let base = base_theme(name);
        if no_color || term == Some("dumb") {
            ansi16_fallback(base.name)
        } else {
            base
        }
    }
}

/// `true` when the environment does not forbid color output.
pub fn color_supported() -> bool {
    env::var_os("NO_COLOR").is_none() && env::var("TERM").ok().as_deref() != Some("dumb")
}

/// The default Obsidian-Vellum plate: warm obsidian ink surface, ivory type,
/// and the single Attic Bronze accent. Crisp `╔═╗` outer frame, sharp `┌─┐`
/// inner cards.
fn athena_mythic() -> Theme {
    Theme {
        name: "athena-mythic",
        palette: Palette {
            ink: Color::Rgb(232, 226, 213),      // warm ivory
            muted: Color::Rgb(154, 145, 128),    // muted sepia
            accent: Color::Rgb(200, 109, 59),    // Attic Bronze
            panel: Color::Rgb(30, 27, 21),       // elevated obsidian panel
            success: Color::Rgb(118, 158, 101),  // Olive Laurel
            warning: Color::Rgb(214, 162, 74),   // Amber Lamp
            error: Color::Rgb(198, 83, 74),      // Carmine Seal
            thinking: Color::Rgb(112, 104, 90),  // faded graphite
            user: Color::Rgb(148, 168, 196),     // Attic blue
            tool: Color::Rgb(196, 156, 92),      // aged brass
        },
        outer_border: DOUBLE,
        card_border: PLAIN,
        truecolor: true,
    }
}

/// The Renaissance print-shop plate: cream parchment paper, sepia ink,
/// terracotta accent, and double rules everywhere.
fn parchment_light() -> Theme {
    Theme {
        name: "parchment-light",
        palette: Palette {
            ink: Color::Rgb(22, 20, 15),         // sepia ink on paper
            muted: Color::Rgb(122, 113, 96),     // faded ink
            accent: Color::Rgb(176, 80, 31),     // Terracotta
            panel: Color::Rgb(205, 198, 183),    // pressed panel
            success: Color::Rgb(96, 130, 82),    // verdigris olive
            warning: Color::Rgb(154, 112, 28),   // iron-gall amber
            error: Color::Rgb(158, 50, 44),      // sealing wax
            thinking: Color::Rgb(140, 132, 118), // graphite ghost
            user: Color::Rgb(84, 104, 140),      // fountain blue
            tool: Color::Rgb(146, 108, 40),      // ochre
        },
        outer_border: DOUBLE,
        card_border: DOUBLE,
        truecolor: true,
    }
}

/// The warm-charcoal plate in Claude's clay tones with rounded cards.
fn claude_dark() -> Theme {
    Theme {
        name: "claude-dark",
        palette: Palette {
            ink: Color::Rgb(226, 222, 214),      // warm paper white
            muted: Color::Rgb(146, 142, 134),
            accent: Color::Rgb(217, 119, 87),    // Clay Coral
            panel: Color::Rgb(40, 39, 37),
            success: Color::Rgb(126, 161, 106),
            warning: Color::Rgb(219, 171, 82),
            error: Color::Rgb(196, 80, 72),
            thinking: Color::Rgb(112, 109, 103),
            user: Color::Rgb(140, 164, 196),
            tool: Color::Rgb(196, 158, 100),
        },
        outer_border: ROUNDED,
        card_border: ROUNDED,
        truecolor: true,
    }
}

/// Kitty's Catppuccin Mocha base with lavender and teal accents, rounded cards.
fn kitty_mocha() -> Theme {
    Theme {
        name: "kitty-mocha",
        palette: Palette {
            ink: Color::Rgb(205, 214, 244),      // Catppuccin text
            muted: Color::Rgb(147, 154, 183),    // overlay0
            accent: Color::Rgb(203, 166, 247),   // Lavender
            panel: Color::Rgb(49, 50, 68),       // surface0
            success: Color::Rgb(148, 226, 213),  // Teal
            warning: Color::Rgb(249, 226, 175),  // Yellow
            error: Color::Rgb(243, 139, 168),    // Red
            thinking: Color::Rgb(110, 115, 141), // overlay1
            user: Color::Rgb(137, 180, 250),     // Sapphire
            tool: Color::Rgb(250, 179, 135),     // Peach
        },
        outer_border: ROUNDED,
        card_border: ROUNDED,
        truecolor: true,
    }
}

fn base_theme(name: &str) -> Theme {
    // Unknown names fall back to the default plate rather than failing.
    match name {
        "parchment-light" => parchment_light(),
        "claude-dark" => claude_dark(),
        "kitty-mocha" => kitty_mocha(),
        _ => athena_mythic(),
    }
}

/// ANSI-16 fallback that preserves every semantic role without TrueColor.
fn ansi16_fallback(name: &'static str) -> Theme {
    Theme {
        name,
        palette: Palette {
            ink: Color::Reset,
            muted: Color::DarkGray,
            accent: Color::Gray,
            panel: Color::Gray,
            success: Color::Green,
            warning: Color::Yellow,
            error: Color::Red,
            thinking: Color::DarkGray,
            user: Color::Cyan,
            tool: Color::Yellow,
        },
        outer_border: PLAIN,
        card_border: PLAIN,
        truecolor: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_all_four_named_themes_with_distinct_geometry() {
        let mythic = Theme::resolve_with("athena-mythic", false, None);
        assert_eq!(mythic.name, "athena-mythic");
        assert!(mythic.truecolor);
        assert_eq!(mythic.outer_border, DOUBLE);
        assert_eq!(mythic.card_border, PLAIN);
        assert_eq!(mythic.palette.accent, Color::Rgb(200, 109, 59));

        let parchment = Theme::resolve_with("parchment-light", false, None);
        assert_eq!(parchment.outer_border, DOUBLE);
        assert_eq!(parchment.card_border, DOUBLE);
        assert_eq!(parchment.palette.ink, Color::Rgb(22, 20, 15));
        assert_eq!(parchment.palette.accent, Color::Rgb(176, 80, 31));

        let claude = Theme::resolve_with("claude-dark", false, None);
        assert_eq!(claude.outer_border, ROUNDED);
        assert_eq!(claude.palette.accent, Color::Rgb(217, 119, 87));

        let kitty = Theme::resolve_with("kitty-mocha", false, None);
        assert_eq!(kitty.outer_border, ROUNDED);
        assert_eq!(kitty.palette.accent, Color::Rgb(203, 166, 247));
    }

    #[test]
    fn unknown_names_fall_back_to_the_default_plate() {
        let theme = Theme::resolve_with("vellichor", false, None);
        assert_eq!(theme.name, "athena-mythic");
        assert_eq!(theme.palette.accent, Color::Rgb(200, 109, 59));
    }

    #[test]
    fn no_color_and_dumb_terminals_degrade_to_the_ansi16_fallback() {
        for term in [Some("dumb"), Some("xterm-256color"), None] {
            let theme = Theme::resolve_with("kitty-mocha", true, term);
            assert!(!theme.truecolor);
            assert_eq!(theme.palette.ink, Color::Reset);
            assert_eq!(theme.palette.error, Color::Red);
            assert_eq!(theme.name, "kitty-mocha", "the chosen plate name survives");
        }
        let dumb = Theme::resolve_with("athena-mythic", false, Some("dumb"));
        assert!(!dumb.truecolor);
        let plain = Theme::resolve_with("athena-mythic", false, Some("xterm-256color"));
        assert!(plain.truecolor);
        assert_eq!(plain.palette.accent, Color::Rgb(200, 109, 59));
    }
}
