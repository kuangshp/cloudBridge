#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod app;
mod model;
mod ssh_client;
mod storage;

fn main() -> eframe::Result<()> {
    let icon = eframe::icon_data::from_png_bytes(include_bytes!("../assets/app-icon.png"))
        .expect("无法读取云桥应用图标");
    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size([1280.0, 800.0])
            .with_min_inner_size([980.0, 640.0])
            .with_icon(icon),
        ..Default::default()
    };
    eframe::run_native(
        "云桥",
        options,
        Box::new(|cc| Ok(Box::new(app::SshStudioApp::new(cc)))),
    )
}
