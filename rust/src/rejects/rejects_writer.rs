use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;

use chrono::{SecondsFormat, Utc};
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RejectEntry<'a> {
	source: &'a str,
	raw_line: &'a str,
	error: &'a str,
	source_line: u64,
	ts: String,
}

// JSONL append-only, un productor por archivo (parse-dni / parse-ruc). Pensado para
// fallos raros (<0.01%), por eso no se rota.
pub struct RejectsWriter {
	writer: BufWriter<File>,
	count: u64,
}

impl RejectsWriter {
	/// # Errors
	/// Falla si no se puede crear el archivo.
	pub fn create(path: &Path) -> io::Result<Self> {
		Ok(Self { writer: BufWriter::with_capacity(64 * 1024, File::create(path)?), count: 0 })
	}

	/// # Errors
	/// Falla si no se puede escribir en el archivo.
	pub fn write(&mut self, source: &str, raw_line: &str, error: &str, source_line: u64) -> io::Result<()> {
		let entry = RejectEntry { source, raw_line, error, source_line, ts: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true) };
		serde_json::to_writer(&mut self.writer, &entry)?;
		self.writer.write_all(b"\n")?;
		self.count += 1;
		Ok(())
	}

	/// # Errors
	/// Falla si no se puede vaciar el buffer al disco.
	pub fn close(mut self) -> io::Result<u64> {
		self.writer.flush()?;
		Ok(self.count)
	}
}
