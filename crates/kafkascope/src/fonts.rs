use std::sync::Arc;

/// Adds a CJK-capable system font as a fallback so message payloads and UI
/// strings render correctly on Chinese/Japanese/Korean content. Failure is
/// non-fatal: egui's bundled fonts still cover Latin text.
pub fn install(ctx: &egui::Context) {
    let candidates = [
        // macOS
        ("/System/Library/Fonts/PingFang.ttc", 0u32),
        ("/System/Library/Fonts/Hiragino Sans GB.ttc", 0),
        ("/System/Library/Fonts/STHeiti Light.ttc", 0),
        ("/System/Library/Fonts/Supplemental/Arial Unicode.ttf", 0),
        // Linux
        ("/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc", 0),
        (
            "/usr/share/fonts/opentype/noto/NotoSansCJKsc-Regular.otf",
            0,
        ),
        ("/usr/share/fonts/truetype/wqy/wqy-microhei.ttc", 0),
        ("/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc", 0),
        // Windows
        ("C:\\Windows\\Fonts\\msyh.ttc", 0),
        ("C:\\Windows\\Fonts\\simhei.ttf", 0),
    ];

    let Some((path, index, bytes)) = candidates.iter().find_map(|(path, index)| {
        let metadata = std::fs::metadata(path).ok()?;
        if metadata.len() < 64 * 1024 {
            return None;
        }
        let bytes = std::fs::read(path).ok()?;
        Some((*path, *index, bytes))
    }) else {
        tracing::debug!("no CJK system font found; using bundled fonts");
        return;
    };

    let font = egui::FontData {
        font: std::borrow::Cow::Owned(bytes),
        index,
        tweak: Default::default(),
    };
    let mut definitions = egui::FontDefinitions::default();
    definitions
        .font_data
        .insert("cjk".to_owned(), Arc::new(font));
    for family in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
        definitions
            .families
            .entry(family)
            .or_default()
            .push("cjk".to_owned());
    }
    ctx.set_fonts(definitions);
    tracing::debug!(path, "loaded CJK fallback font");
}
