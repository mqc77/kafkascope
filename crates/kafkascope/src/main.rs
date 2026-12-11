#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod app;
mod fonts;
mod theme;
mod worker;

use std::sync::Arc;

fn main() -> eframe::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "kafkascope=info,kafkascope_core=info".into()),
        )
        .with_target(false)
        .init();

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1280.0, 820.0])
            .with_min_inner_size([980.0, 620.0])
            .with_title("Kafkascope")
            .with_icon(Arc::new(app_icon())),
        ..Default::default()
    };

    eframe::run_native(
        "Kafkascope",
        options,
        Box::new(|cc| {
            fonts::install(&cc.egui_ctx);
            Ok(Box::new(app::KafkascopeApp::new(cc)))
        }),
    )
}

/// Procedural 64x64 window icon: accent-gradient disc with a dark "K".
fn app_icon() -> egui::IconData {
    let size = 64u32;
    let mut rgba = Vec::with_capacity((size * size * 4) as usize);
    for y in 0..size {
        for x in 0..size {
            let px = x as f32 + 0.5;
            let py = y as f32 + 0.5;
            let dx = px - 32.0;
            let dy = py - 32.0;
            let distance = (dx * dx + dy * dy).sqrt();

            let k_stroke = (20.0..=25.0).contains(&px) && (16.0..=48.0).contains(&py)
                || segment_distance(px, py, 24.0, 32.0, 45.0, 15.0) < 3.0
                || segment_distance(px, py, 24.0, 32.0, 45.0, 49.0) < 3.0;

            let color = if distance <= 30.0 {
                if k_stroke {
                    [0x0b, 0x0e, 0x13, 0xff]
                } else {
                    let t = ((px + py) / 128.0).clamp(0.0, 1.0);
                    [
                        lerp(0x5b, 0x3f, t),
                        lerp(0x9d, 0xb9, t),
                        lerp(0xff, 0x50, t),
                        0xff,
                    ]
                }
            } else {
                [0x11, 0x14, 0x1b, 0xff]
            };
            rgba.extend_from_slice(&color);
        }
    }
    egui::IconData {
        rgba,
        width: size,
        height: size,
    }
}

fn lerp(start: u8, end: u8, t: f32) -> u8 {
    (start as f32 + (end as f32 - start as f32) * t).round() as u8
}

fn segment_distance(px: f32, py: f32, ax: f32, ay: f32, bx: f32, by: f32) -> f32 {
    let dx = bx - ax;
    let dy = by - ay;
    let length_squared = dx * dx + dy * dy;
    let t = if length_squared == 0.0 {
        0.0
    } else {
        (((px - ax) * dx + (py - ay) * dy) / length_squared).clamp(0.0, 1.0)
    };
    let closest_x = ax + t * dx;
    let closest_y = ay + t * dy;
    ((px - closest_x).powi(2) + (py - closest_y).powi(2)).sqrt()
}
