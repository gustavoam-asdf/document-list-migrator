use std::future::Future;

use crate::sync::domain::entity::Entity;
use crate::sync::domain::line_reader::BoxLineReader;

pub trait DatabaseBaseline {
	// Volcado ordenado por clave de lo que la tabla tiene hoy.
	fn dump(&self, entity: Entity) -> impl Future<Output = anyhow::Result<BoxLineReader>>;
}
