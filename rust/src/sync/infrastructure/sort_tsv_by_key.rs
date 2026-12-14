use std::path::Path;

use crate::stream::file_line_reader::FileLineReader;
use crate::sync::domain::line_reader::LineReader;
use crate::sync::infrastructure::key_sorter::KeySorter;
use crate::sync::infrastructure::sort_settings::SortSettings;

// Ordena un archivo COPY-text por clave y borra la entrada. Bloqueante: llamar desde un hilo propio.
/// # Errors
/// Falla si no se puede leer la entrada o escribir la salida.
pub fn sort_tsv_by_key(input: &Path, output: &Path, tmp_dir: &Path, settings: &SortSettings) -> anyhow::Result<()> {
	let mut sorter = KeySorter::new(tmp_dir, settings);
	let mut reader = FileLineReader::open(input)?;
	let mut line = Vec::new();
	while reader.read_line(&mut line)? {
		sorter.push(&line)?;
	}
	drop(reader);
	sorter.finish(output)?;
	std::fs::remove_file(input)?;
	Ok(())
}
