use document_list_migrator::shared::rate_limiter::RateWindow;

// Reloj falso: cada espera avanza el tiempo y queda registrada.
struct FakeClock {
	now_ms: f64,
	sleeps: Vec<f64>,
}

impl FakeClock {
	fn new() -> Self {
		Self { now_ms: 0.0, sleeps: Vec::new() }
	}

	fn consume(&mut self, window: &mut RateWindow, units: u32) {
		let wait = window.reserve(units, self.now_ms);
		if wait > 0.0 {
			self.sleeps.push(wait);
			self.now_ms += wait;
		}
	}
}

#[test]
fn espera_lo_necesario_para_no_superar_el_ritmo_promedio() {
	let (mut clock, mut window) = (FakeClock::new(), RateWindow::new(1000));

	clock.consume(&mut window, 500);
	clock.consume(&mut window, 500);

	assert_eq!(clock.sleeps, [500.0, 500.0]);
}

#[test]
fn no_espera_si_el_trabajo_ya_fue_mas_lento_que_el_limite() {
	let (mut clock, mut window) = (FakeClock::new(), RateWindow::new(1000));

	clock.consume(&mut window, 100);
	clock.now_ms += 500.0;
	clock.consume(&mut window, 100);

	assert_eq!(clock.sleeps, [100.0]);
}

#[test]
fn el_tiempo_ocioso_entre_fases_no_se_acumula_como_credito_para_una_rafaga() {
	let (mut clock, mut window) = (FakeClock::new(), RateWindow::new(1000));

	clock.consume(&mut window, 1000);
	clock.now_ms += 60_000.0;
	clock.consume(&mut window, 1000);

	assert_eq!(clock.sleeps, [1000.0, 1000.0]);
}

#[test]
fn con_limite_0_no_frena() {
	let (mut clock, mut window) = (FakeClock::new(), RateWindow::new(0));

	clock.consume(&mut window, 1_000_000);

	assert_eq!(clock.sleeps, Vec::<f64>::new());
}
