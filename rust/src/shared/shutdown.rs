use std::sync::OnceLock;

// La primera señal recibida. Los bucles largos la consultan entre lotes y salen limpio.
static SHUTDOWN_REASON: OnceLock<&'static str> = OnceLock::new();

pub fn shutdown_reason() -> Option<String> {
	SHUTDOWN_REASON.get().map(|reason| (*reason).to_owned())
}

fn trigger(reason: &'static str) {
	if SHUTDOWN_REASON.set(reason).is_ok() {
		eprintln!("[shutdown] requested by {reason} — draining gracefully");
	}
}

#[cfg(unix)]
/// # Errors
/// Falla si el sistema no permite registrar las señales.
pub fn install_signal_handlers() -> std::io::Result<()> {
	use tokio::signal::unix::{SignalKind, signal};

	for (kind, name) in [(SignalKind::terminate(), "SIGTERM"), (SignalKind::interrupt(), "SIGINT"), (SignalKind::hangup(), "SIGHUP")] {
		let mut stream = signal(kind)?;
		tokio::spawn(async move {
			while stream.recv().await.is_some() {
				trigger(name);
			}
		});
	}
	Ok(())
}

#[cfg(not(unix))]
/// # Errors
/// Falla si el sistema no permite registrar las señales.
pub fn install_signal_handlers() -> std::io::Result<()> {
	tokio::spawn(async {
		if tokio::signal::ctrl_c().await.is_ok() {
			trigger("SIGINT");
		}
	});
	Ok(())
}
