mod appearance;
mod kit;
mod platform;
mod updates;
mod views;
mod worker;

use std::path::PathBuf;

use gpui::{AppContext, Bounds, TaskExt, TitlebarOptions, WindowBounds, WindowOptions, px, size};
use gpui_component::Root;

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "oxdrive_ui=info".into()),
        )
        .init();

    let mut socket_path = platform::default_socket_path();
    let mut smoke_exit = false;
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--smoke" {
            smoke_exit = true;
        } else if arg == "--socket" {
            if let Some(val) = args.next() {
                socket_path = PathBuf::from(val);
            }
        } else if arg == "--version" || arg == "-V" {
            println!("oxdrive-ui {}", env!("CARGO_PKG_VERSION"));
            return;
        }
    }

    gpui_platform::application()
        .with_assets(gpui_kit_assets::Assets)
        .run(move |cx| {
            gpui_component::init(cx);
            appearance::init(cx);

            let bounds = Bounds::centered(None, size(px(880.0), px(580.0)), cx);
            cx.spawn(async move |cx| -> gpui::Result<()> {
                cx.open_window(
                    WindowOptions {
                        window_bounds: Some(WindowBounds::Windowed(bounds)),
                        titlebar: Some(TitlebarOptions {
                            title: Some("OXDrive".into()),
                            ..Default::default()
                        }),
                        window_min_size: Some(size(px(380.0), px(480.0))),
                        app_id: Some("dev.oxstack.oxdrive".into()),
                        ..Default::default()
                    },
                    |window, cx| {
                        appearance::observe_window(window);
                        let wb = cx.new(|cx| {
                            views::OxDriveWorkbench::new(socket_path, smoke_exit, window, cx)
                        });
                        cx.new(|cx| Root::new(wb, window, cx))
                    },
                )?;
                cx.update(|cx| cx.activate(true));
                Ok(())
            })
            .detach_and_log_err(cx);

            cx.on_window_closed(|cx, _| {
                if cx.windows().is_empty() {
                    cx.quit();
                }
            })
            .detach();
        });
}
