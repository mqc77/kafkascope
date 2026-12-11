use egui::{Color32, Stroke, Visuals};
use kafkascope_core::config::ThemeMode;
use kafkascope_core::model::Severity;

pub const ACCENT: Color32 = Color32::from_rgb(0x5b, 0x9d, 0xff);
pub const SUCCESS: Color32 = Color32::from_rgb(0x3f, 0xb9, 0x50);
pub const WARNING: Color32 = Color32::from_rgb(0xd2, 0x99, 0x22);
pub const CRITICAL: Color32 = Color32::from_rgb(0xf8, 0x51, 0x49);
pub const MUTED: Color32 = Color32::from_rgb(0x8b, 0x95, 0xa7);

pub fn apply(ctx: &egui::Context, mode: ThemeMode) {
    let dark = match mode {
        ThemeMode::Dark => true,
        ThemeMode::Light => false,
        ThemeMode::System => ctx.style().visuals.dark_mode,
    };

    let mut visuals = if dark {
        Visuals::dark()
    } else {
        Visuals::light()
    };
    if dark {
        visuals.panel_fill = Color32::from_rgb(0x11, 0x14, 0x1b);
        visuals.window_fill = Color32::from_rgb(0x17, 0x1b, 0x25);
        visuals.extreme_bg_color = Color32::from_rgb(0x0b, 0x0e, 0x13);
        visuals.faint_bg_color = Color32::from_rgb(0x1a, 0x1f, 0x2a);
        visuals.override_text_color = Some(Color32::from_rgb(0xe6, 0xe9, 0xef));
        visuals.window_stroke = Stroke::new(1.0_f32, Color32::from_rgb(0x2a, 0x31, 0x40));
    } else {
        visuals.panel_fill = Color32::from_rgb(0xf7, 0xf8, 0xfa);
        visuals.window_fill = Color32::WHITE;
        visuals.extreme_bg_color = Color32::from_rgb(0xee, 0xf0, 0xf4);
        visuals.faint_bg_color = Color32::from_rgb(0xf0, 0xf2, 0xf5);
        visuals.override_text_color = Some(Color32::from_rgb(0x1a, 0x1d, 0x23));
        visuals.window_stroke = Stroke::new(1.0_f32, Color32::from_rgb(0xd8, 0xdd, 0xe5));
    }
    visuals.selection.bg_fill = ACCENT.gamma_multiply(0.35);
    visuals.selection.stroke = Stroke::new(1.0_f32, ACCENT);
    visuals.hyperlink_color = ACCENT;
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0_f32, ACCENT.gamma_multiply(0.7));
    visuals.widgets.active.bg_stroke = Stroke::new(1.0_f32, ACCENT);
    ctx.set_visuals(visuals);
}

pub fn severity_color(severity: Severity) -> Color32 {
    match severity {
        Severity::Info => ACCENT,
        Severity::Warning => WARNING,
        Severity::Critical => CRITICAL,
    }
}

pub fn status_color(state: &str) -> Color32 {
    match state.to_ascii_lowercase().as_str() {
        "stable" => SUCCESS,
        "empty" => MUTED,
        "dead" => CRITICAL,
        _ => WARNING,
    }
}
