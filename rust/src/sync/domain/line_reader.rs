use std::io;

// Fuente de líneas de un snapshot (archivo, volcado o memoria en tests).
pub trait LineReader: Send {
	// Deja en `buf` la próxima línea sin el "\n" final; `false` al terminar.
	/// # Errors
	/// Falla si falla la lectura subyacente.
	fn read_line(&mut self, buf: &mut Vec<u8>) -> io::Result<bool>;
}

pub type BoxLineReader = Box<dyn LineReader>;
