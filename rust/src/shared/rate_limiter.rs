use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

// Tras una pausa más larga que esto (p. ej. entre fases) la ventana se reinicia: el
// tiempo ocioso no se acumula como crédito para una ráfaga posterior.
const IDLE_RESET_MS: f64 = 1000.0;

// Cálculo puro del ritmo: cuánto esperar para que el promedio no supere el tope.
#[derive(Debug)]
pub struct RateWindow {
	max_per_second: f64,
	window_start_ms: f64,
	units_in_window: f64,
	last_consume_ms: f64,
}

impl RateWindow {
	// 0 = sin límite.
	#[must_use]
	pub fn new(max_per_second: u32) -> Self {
		Self { max_per_second: f64::from(max_per_second), window_start_ms: 0.0, units_in_window: 0.0, last_consume_ms: 0.0 }
	}

	// Milisegundos a esperar antes de seguir, dado el instante actual.
	pub fn reserve(&mut self, units: u32, now_ms: f64) -> f64 {
		if self.max_per_second <= 0.0 || units == 0 {
			return 0.0;
		}
		if self.units_in_window == 0.0 || now_ms - self.last_consume_ms > IDLE_RESET_MS {
			self.window_start_ms = now_ms;
			self.units_in_window = 0.0;
		}
		self.units_in_window += f64::from(units);
		let earliest = self.window_start_ms + self.units_in_window / self.max_per_second * 1000.0;
		let wait = (earliest - now_ms).max(0.0);
		self.last_consume_ms = now_ms + wait;
		wait
	}
}

// Acota el ritmo promedio a `max_per_second` unidades (filas). Compartido entre llamadores
// concurrentes, el tope vale para el total.
pub struct RateLimiter {
	window: Mutex<RateWindow>,
	origin: Instant,
}

impl RateLimiter {
	#[must_use]
	pub fn new(max_per_second: u32) -> Self {
		Self { window: Mutex::new(RateWindow::new(max_per_second)), origin: Instant::now() }
	}

	pub async fn consume(&self, units: u32) {
		let now_ms = self.origin.elapsed().as_secs_f64() * 1000.0;
		let wait_ms = self.window.lock().unwrap_or_else(PoisonError::into_inner).reserve(units, now_ms);
		if wait_ms > 0.0 {
			tokio::time::sleep(Duration::from_secs_f64(wait_ms / 1000.0)).await;
		}
	}
}
