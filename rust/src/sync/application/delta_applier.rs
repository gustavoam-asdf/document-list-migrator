use std::future::Future;

use crate::sync::domain::entity::DeltaStream;

pub trait DeltaApplier {
	// Aplica el lote y suma su tamaño al progreso del stream en la misma transacción.
	fn apply(&self, stream: DeltaStream, items: Vec<Vec<u8>>) -> impl Future<Output = anyhow::Result<()>>;
}
