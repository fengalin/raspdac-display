//! RaspDAC Display Service: monitors MPD, an MPRIS player & charge point (via ocpp-server)
//! and drives a Winstar 2x16 HD44780-compatible OLED display.

use tokio::sync::mpsc;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::info;

use raspdac_display::{ChargeSystemListener, Display, MpdPlayer, PibuzPlayer, PlayerAggregator};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use tracing_subscriber::{filter::LevelFilter, prelude::*};

    let env_filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();
    let with_debug = env_filter
        .max_level_hint()
        .is_some_and(|l| l >= LevelFilter::DEBUG);

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_thread_ids(with_debug)
                .with_line_number(with_debug),
        )
        .with(env_filter)
        .init();

    let token = CancellationToken::new();
    let tracker = TaskTracker::new();

    let (display_cmd_tx, display_cmd_rx) = mpsc::channel(8);
    let display = Display::new(display_cmd_rx).await?;

    let (player_update_tx, player_update_rx) = mpsc::channel(8);
    let agg = PlayerAggregator::new(player_update_rx, display_cmd_tx.clone());
    let pibuz = PibuzPlayer::new("pibuz", player_update_tx.clone());
    let mpd = MpdPlayer::new(player_update_tx);
    let charge_system_listener = ChargeSystemListener::new(display_cmd_tx);

    tracker.spawn(display.into_task(token.clone()));
    tracker.spawn(agg.into_task(token.clone()));
    tracker.spawn(pibuz.into_task(token.clone()));
    tracker.spawn(mpd.into_task(token.clone()));
    tracker.spawn(charge_system_listener.into_task(token.clone()));

    info!("RaspDAC Display Service started");
    tokio::signal::ctrl_c().await?;

    info!("Shutting down...");
    token.cancel();
    tracker.close();
    tracker.wait().await;

    info!("Shut down complete.");
    Ok(())
}
