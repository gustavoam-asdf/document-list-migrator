use std::error::Error as StdError;

use deadpool_postgres::PoolError;

fn postgres_errors(error: &anyhow::Error) -> impl Iterator<Item = &tokio_postgres::Error> {
	error.chain().filter_map(|cause| {
		cause.downcast_ref::<tokio_postgres::Error>().or_else(|| match cause.downcast_ref::<PoolError>() {
			Some(PoolError::Backend(inner)) => Some(inner),
			_ => None,
		})
	})
}

#[must_use]
pub fn sql_state(error: &anyhow::Error) -> Option<String> {
	postgres_errors(error).find_map(|pg| pg.code().map(|code| code.code().to_owned()))
}

// Distingue errores de conexión (reintentar el mismo lote) de errores de fila corrupta.
#[must_use]
pub fn is_connection_error(error: &anyhow::Error) -> bool {
	let pool_unavailable =
		error.chain().any(|cause| matches!(cause.downcast_ref::<PoolError>(), Some(PoolError::Timeout(_) | PoolError::Closed)));
	let io = error.chain().any(<dyn StdError>::is::<std::io::Error>);
	let connection_lost = postgres_errors(error).any(|pg| {
		pg.is_closed()
			|| pg.source().is_some_and(<dyn StdError>::is::<std::io::Error>)
			|| pg.code().is_some_and(|code| {
				let code = code.code();
				code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03")
			})
	});
	pool_unavailable || io || connection_lost
}

// "código | mensaje | detalle", lo que va a migrator.sync_rejects.
pub fn describe_pg_error(error: &anyhow::Error) -> String {
	if let Some(db_error) = postgres_errors(error).find_map(tokio_postgres::Error::as_db_error) {
		let mut parts = vec![db_error.code().code().to_owned(), db_error.message().to_owned()];
		if let Some(detail) = db_error.detail() {
			parts.push(detail.to_owned());
		}
		return parts.join(" | ");
	}
	format!("{error:#}")
}
