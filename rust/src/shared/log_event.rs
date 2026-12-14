use serde_json::{Value, json};

// Una línea JSON en stdout: contrato estable para metric filters de CloudWatch Logs
// (`{ $.event = "sync_summary" && $.pendingRejects > 0 }`). No cambiar `event`, `status`,
// `pendingRejects`, `rejected` ni `level` sin avisar a la infra que los filtra.
pub fn log_event(event: &Value) {
	println!("{event}");
}

// Algo falló pero la corrida siguió (sale con 0): el exit code no lo delata.
pub fn log_warning(level: &str, component: &str, message: &str) {
	log_event(&json!({ "event": "sync_warning", "level": level, "component": component, "message": message }));
}
