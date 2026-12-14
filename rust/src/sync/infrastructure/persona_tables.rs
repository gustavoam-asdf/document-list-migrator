use crate::sync::domain::entity::Entity;

pub struct TableSpec {
	pub table: &'static str,
	pub key: &'static str,
	// Mismo orden que las columnas de la fila COPY-text del snapshot.
	pub columns: &'static [&'static str],
}

const PERSONA_NATURAL: TableSpec = TableSpec { table: "PersonaNatural", key: "dni", columns: &["dni", "nombreCompleto"] };

const PERSONA_JURIDICA: TableSpec = TableSpec {
	table: "PersonaJuridica",
	key: "ruc",
	columns: &[
		"ruc",
		"razonSocial",
		"estado",
		"condicionDomicilio",
		"tipoVia",
		"nombreVia",
		"codigoZona",
		"tipoZona",
		"numero",
		"interior",
		"lote",
		"departamento",
		"manzana",
		"kilometro",
		"codigoUbigeo",
	],
};

#[must_use]
pub fn persona_table(entity: Entity) -> &'static TableSpec {
	match entity {
		Entity::Dni => &PERSONA_NATURAL,
		Entity::Ruc => &PERSONA_JURIDICA,
	}
}

#[must_use]
pub fn quote(identifier: &str) -> String {
	format!("\"{identifier}\"")
}
