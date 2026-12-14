use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use crate::sync::domain::row_key::row_key;
use crate::sync::infrastructure::sort_settings::SortSettings;

const WRITE_BUFFER_BYTES: usize = 8 * 1024 * 1024;
const RUN_READ_BUFFER_BYTES: usize = 256 * 1024;

#[derive(Clone, Copy)]
struct Entry {
	// Primeros 8 bytes de la clave: decide casi todas las comparaciones sin tocar la fila.
	prefix: u64,
	start: u32,
	len: u32,
}

const ENTRY_BYTES: usize = size_of::<Entry>();

// Ordena filas COPY-text por clave (orden de bytes, estable) sin salir del proceso: junta
// filas hasta `buffer_bytes`, ordena ese tramo en memoria y lo vuelca a disco; al cerrar
// mezcla los tramos. Mismo resultado que `LC_ALL=C sort -s -t'\t' -k1,1`, con una pasada
// menos por disco (las filas llegan ya en tramos, sin archivo crudo intermedio).
// Bloqueante: usar desde un hilo propio.
pub struct KeySorter {
	tmp_dir: PathBuf,
	budget: usize,
	data: Vec<u8>,
	index: Vec<Entry>,
	runs: Vec<PathBuf>,
	rows: u64,
}

impl KeySorter {
	#[must_use]
	pub fn new(tmp_dir: &Path, settings: &SortSettings) -> Self {
		// Los offsets del tramo son u32.
		let budget = settings.buffer_bytes.min(u32::MAX as usize);
		Self { tmp_dir: tmp_dir.to_owned(), budget, data: Vec::new(), index: Vec::new(), runs: Vec::new(), rows: 0 }
	}

	/// # Errors
	/// Falla si no se puede volcar un tramo a disco.
	pub fn push(&mut self, row: &[u8]) -> io::Result<()> {
		if !self.index.is_empty() && self.data.len() + row.len() + (self.index.len() + 1) * ENTRY_BYTES > self.budget {
			self.spill()?;
		}
		if self.data.capacity() == 0 {
			self.data.reserve_exact(self.budget);
		}
		let start = u32::try_from(self.data.len()).map_err(io::Error::other)?;
		let len = u32::try_from(row.len()).map_err(io::Error::other)?;
		self.data.extend_from_slice(row);
		self.index.push(Entry { prefix: key_prefix(row_key(row)), start, len });
		self.rows += 1;
		Ok(())
	}

	#[must_use]
	pub fn rows(&self) -> u64 {
		self.rows
	}

	// Deja en `output` todas las filas ordenadas; devuelve cuántos tramos hicieron falta.
	/// # Errors
	/// Falla si falla la escritura o la lectura de los tramos.
	pub fn finish(mut self, output: &Path) -> io::Result<usize> {
		if self.runs.is_empty() {
			self.sort_in_memory();
			let mut out = BufWriter::with_capacity(WRITE_BUFFER_BYTES, File::create(output)?);
			self.write_sorted(&mut out)?;
			out.flush()?;
			return Ok(1);
		}
		if !self.index.is_empty() {
			self.spill()?;
		}
		self.data = Vec::new();
		self.index = Vec::new();
		merge_runs(&self.runs, output)?;
		for run in &self.runs {
			std::fs::remove_file(run)?;
		}
		std::fs::remove_dir(&self.tmp_dir).ok();
		Ok(self.runs.len())
	}

	fn row(&self, entry: Entry) -> &[u8] {
		&self.data[entry.start as usize..entry.start as usize + entry.len as usize]
	}

	// `start` crece con el orden de llegada: desempatar por él vuelve estable el sort.
	fn sort_in_memory(&mut self) {
		let mut index = std::mem::take(&mut self.index);
		index.sort_unstable_by(|a, b| {
			a.prefix.cmp(&b.prefix).then_with(|| row_key(self.row(*a)).cmp(row_key(self.row(*b)))).then(a.start.cmp(&b.start))
		});
		self.index = index;
	}

	fn write_sorted(&self, out: &mut impl Write) -> io::Result<()> {
		for entry in &self.index {
			out.write_all(self.row(*entry))?;
			out.write_all(b"\n")?;
		}
		Ok(())
	}

	fn spill(&mut self) -> io::Result<()> {
		self.sort_in_memory();
		std::fs::create_dir_all(&self.tmp_dir)?;
		let path = self.tmp_dir.join(format!("run-{}.tsv", self.runs.len()));
		let mut out = BufWriter::with_capacity(WRITE_BUFFER_BYTES, File::create(&path)?);
		self.write_sorted(&mut out)?;
		out.flush()?;
		self.runs.push(path);
		self.data.clear();
		self.index.clear();
		Ok(())
	}
}

// Rellena con ceros: si a <= b entonces prefix(a) <= prefix(b), y el empate se resuelve
// comparando la clave entera.
fn key_prefix(key: &[u8]) -> u64 {
	let mut bytes = [0u8; 8];
	let len = key.len().min(8);
	bytes[..len].copy_from_slice(&key[..len]);
	u64::from_be_bytes(bytes)
}

struct Run {
	reader: BufReader<File>,
	line: Vec<u8>,
}

impl Run {
	fn advance(&mut self) -> io::Result<bool> {
		self.line.clear();
		if self.reader.read_until(b'\n', &mut self.line)? == 0 {
			return Ok(false);
		}
		if self.line.last() == Some(&b'\n') {
			self.line.pop();
		}
		Ok(true)
	}
}

// Mezcla k tramos ordenados con un heap de índices. A igual clave gana el tramo anterior
// (llegó antes): la mezcla conserva la estabilidad.
fn merge_runs(paths: &[PathBuf], output: &Path) -> io::Result<()> {
	let mut runs = Vec::with_capacity(paths.len());
	let mut heap = Vec::with_capacity(paths.len());
	for path in paths {
		let mut run = Run { reader: BufReader::with_capacity(RUN_READ_BUFFER_BYTES, File::open(path)?), line: Vec::new() };
		if run.advance()? {
			heap.push(runs.len());
		}
		runs.push(run);
	}
	let less = |runs: &[Run], a: usize, b: usize| (row_key(&runs[a].line), a) < (row_key(&runs[b].line), b);
	for position in (0..heap.len() / 2).rev() {
		sift_down(&mut heap, position, &runs, less);
	}

	let mut out = BufWriter::with_capacity(WRITE_BUFFER_BYTES, File::create(output)?);
	while let Some(&top) = heap.first() {
		out.write_all(&runs[top].line)?;
		out.write_all(b"\n")?;
		if !runs[top].advance()? {
			heap.swap_remove(0);
		}
		sift_down(&mut heap, 0, &runs, less);
	}
	out.flush()
}

fn sift_down(heap: &mut [usize], mut position: usize, runs: &[Run], less: impl Fn(&[Run], usize, usize) -> bool) {
	loop {
		let (left, right) = (2 * position + 1, 2 * position + 2);
		let mut smallest = position;
		if left < heap.len() && less(runs, heap[left], heap[smallest]) {
			smallest = left;
		}
		if right < heap.len() && less(runs, heap[right], heap[smallest]) {
			smallest = right;
		}
		if smallest == position {
			return;
		}
		heap.swap(position, smallest);
		position = smallest;
	}
}
