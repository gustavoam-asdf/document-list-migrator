use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, bail};
use zip::ZipArchive;

use crate::net::http::{download, head};
use crate::rejects::rejects_writer::RejectsWriter;
use crate::stream::file_line_reader::FileLineReader;
use crate::sync::application::snapshot_source::{PreparedSnapshot, SnapshotSource};
use crate::sync::domain::entity::{Entity, PerEntity};
use crate::sync::domain::line_reader::BoxLineReader;
use crate::sync::domain::parse_padron_line::{PadronLineParser, ParseOutcome};
use crate::sync::domain::source_version::SourceVersion;
use crate::sync::infrastructure::key_sorter::KeySorter;
use crate::sync::infrastructure::sort_settings::SortSettings;
use crate::text::windows1252::decode_into;

const ZIP_READ_BUFFER_BYTES: usize = 1024 * 1024;

pub struct SunatSnapshotSource {
	pub http: reqwest::Client,
	pub remote_zip_url: String,
	pub work_dir: PathBuf,
	pub rejects_dir: PathBuf,
	pub sort: Arc<SortSettings>,
}

impl SnapshotSource for SunatSnapshotSource {
	// El ETag del zip (servido por Cloudflare, estable entre nodos). Si el HEAD falla, la
	// corrida no se salta: se descarga igual.
	async fn current_version(&self) -> SourceVersion {
		let headers = match head(&self.http, &self.remote_zip_url, "padrón").await {
			Ok(headers) => headers,
			Err(error) => {
				eprintln!("[snapshot] no se pudo leer la huella del padrón: {error:#}");
				return SourceVersion::Unknown;
			}
		};
		let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok()).map(str::to_owned);
		let etag = header("etag").map(|etag| etag.strip_prefix("W/").map(str::to_owned).unwrap_or(etag));
		let last_modified = header("last-modified");
		println!(
			"[snapshot] padrón publicado: etag={} last-modified={}",
			etag.as_deref().unwrap_or("-"),
			last_modified.as_deref().unwrap_or("-")
		);
		match (etag, last_modified, header("content-length")) {
			(Some(etag), _, _) => SourceVersion::Known(etag),
			(None, Some(last_modified), Some(length)) => SourceVersion::Known(format!("{last_modified}|{length}")),
			_ => SourceVersion::Unknown,
		}
	}

	async fn prepare(&self, id: &str) -> anyhow::Result<PreparedSnapshot> {
		let dir = self.work_dir.join(id);
		if self.work_dir.exists() {
			tokio::fs::remove_dir_all(&self.work_dir).await?;
		}
		tokio::fs::create_dir_all(&dir).await?;
		tokio::fs::create_dir_all(&self.rejects_dir).await?;

		let zip_file = dir.join("padron.zip");
		println!("[snapshot] descargando padrón");
		let bytes = download(&self.http, &self.remote_zip_url, &zip_file, "padrón").await?;
		println!("[snapshot] padrón descargado: {} MB", bytes / 1024 / 1024);

		// Se descomprime en streaming desde el zip: el .txt (~1,5 GB) nunca toca el disco.
		println!("[snapshot] procesando padrón");
		let (id, rejects_dir, sort) = (id.to_owned(), self.rejects_dir.clone(), Arc::clone(&self.sort));
		let prepared = tokio::task::spawn_blocking(move || parse_padron_zip(&id, &zip_file, &dir, &rejects_dir, &sort))
			.await
			.context("el hilo de parseo terminó con pánico")??;
		Ok(prepared)
	}

	fn read(&self, snapshot: &PreparedSnapshot, entity: Entity) -> anyhow::Result<BoxLineReader> {
		Ok(Box::new(FileLineReader::open(snapshot.files.get(entity))?))
	}
}

struct EntityOutput {
	sorter: KeySorter,
	rejects: RejectsWriter,
	source: &'static str,
}

impl EntityOutput {
	fn create(dir: &Path, rejects_dir: &Path, entity: Entity, sort: &SortSettings) -> anyhow::Result<Self> {
		let name = entity.name();
		Ok(Self {
			sorter: KeySorter::new(&dir.join(format!("tmp-{name}")), sort),
			rejects: RejectsWriter::create(&rejects_dir.join(format!("parse-{name}.jsonl")))?,
			source: match entity {
				Entity::Dni => "parse-dni",
				Entity::Ruc => "parse-ruc",
			},
		})
	}

	fn route(&mut self, outcome: &ParseOutcome, row: &str, line: &str, source_line: u64) -> anyhow::Result<()> {
		match outcome {
			ParseOutcome::Row => self.sorter.push(row.as_bytes())?,
			ParseOutcome::Reject(reason) => self.rejects.write(self.source, line, reason, source_line)?,
			ParseOutcome::Skip => {}
		}
		Ok(())
	}
}

// El zip con su única entrada .txt.
fn open_padron_txt(zip_file: &Path) -> anyhow::Result<(ZipArchive<BufReader<File>>, String)> {
	let archive = ZipArchive::new(BufReader::new(File::open(zip_file)?)).context("el padrón no es un zip válido")?;
	let txt_names = archive
		.file_names()
		.filter_map(|name| name.ok().filter(|name| name.ends_with(".txt")).map(std::borrow::Cow::into_owned))
		.collect::<Vec<String>>();
	let [txt_name] = txt_names.as_slice() else {
		bail!("el zip del padrón trae {} archivos .txt, se esperaba 1", txt_names.len());
	};
	let txt_name = txt_name.clone();
	Ok((archive, txt_name))
}

fn finish_sorter(sorter: KeySorter, output: &Path, entity: Entity) -> anyhow::Result<()> {
	let start = Instant::now();
	let runs = sorter.finish(output)?;
	println!("[snapshot] {} ordenado en {}ms ({runs} tramos)", entity.name(), start.elapsed().as_millis());
	Ok(())
}

/// # Errors
/// Falla si el zip no trae el .txt del padrón o si falla la escritura o el `sort`.
pub fn parse_padron_zip(
	id: &str,
	zip_file: &Path,
	dir: &Path,
	rejects_dir: &Path,
	sort: &SortSettings,
) -> anyhow::Result<PreparedSnapshot> {
	let (mut archive, txt_name) = open_padron_txt(zip_file)?;
	let mut reader = BufReader::with_capacity(ZIP_READ_BUFFER_BYTES, archive.by_name(&txt_name)?);

	let mut dni = EntityOutput::create(dir, rejects_dir, Entity::Dni, sort)?;
	let mut ruc = EntityOutput::create(dir, rejects_dir, Entity::Ruc, sort)?;
	let mut parser = PadronLineParser::default();
	let (mut raw, mut line, mut row) = (Vec::new(), String::new(), String::new());
	let mut source_line = 0u64;
	let mut header_skipped = false;

	loop {
		raw.clear();
		if reader.read_until(b'\n', &mut raw)? == 0 {
			break;
		}
		if raw.last() == Some(&b'\n') {
			raw.pop();
		}
		source_line += 1;
		decode_into(&raw, &mut line);
		if !header_skipped && line.starts_with("RUC") {
			header_skipped = true;
			continue;
		}
		let outcome = parser.parse_dni_line(&line, &mut row);
		dni.route(&outcome, &row, &line, source_line)?;
		let outcome = parser.parse_ruc_line(&line, &mut row);
		ruc.route(&outcome, &row, &line, source_line)?;
	}
	drop(reader);
	drop(archive);
	std::fs::remove_file(zip_file)?;

	let rows = PerEntity { dni: dni.sorter.rows(), ruc: ruc.sorter.rows() };
	let files = PerEntity { dni: dir.join("dni.tsv"), ruc: dir.join("ruc.tsv") };
	let parse_rejects = PerEntity { dni: dni.rejects.close()?, ruc: ruc.rejects.close()? };

	// Las mezclas de tramos van en paralelo: son E/S casi todo.
	let (dni_output, ruc_output) = (&files.dni, &files.ruc);
	std::thread::scope(|scope| -> anyhow::Result<()> {
		let dni_sort = scope.spawn(move || finish_sorter(dni.sorter, dni_output, Entity::Dni));
		finish_sorter(ruc.sorter, ruc_output, Entity::Ruc)?;
		dni_sort.join().map_err(|_| anyhow::anyhow!("el sort de dni terminó con pánico"))?
	})?;

	println!(
		"[snapshot] {id} listo | líneas={source_line} | dni={} (rechazos {}) | ruc={} (rechazos {})",
		rows.dni, parse_rejects.dni, rows.ruc, parse_rejects.ruc
	);
	Ok(PreparedSnapshot { id: id.to_owned(), files, rows, parse_rejects })
}
