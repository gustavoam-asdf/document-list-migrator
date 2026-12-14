use std::cmp::Ordering;
use std::collections::HashSet;
use std::hash::BuildHasher;
use std::io;

use crate::sync::domain::line_reader::LineReader;
use crate::sync::domain::row_key::row_key;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiffStats {
	pub upserts: u64,
	pub deletes: u64,
	pub unchanged: u64,
	pub base_duplicates: u64,
	pub next_duplicates: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum DiffError {
	#[error("snapshot {side} no está ordenado: \"{key}\" aparece después de \"{previous_key}\"")]
	Unsorted { side: &'static str, previous_key: String, key: String },
	#[error(transparent)]
	Io(#[from] io::Error),
	#[error(transparent)]
	Sink(anyhow::Error),
}

// Cursor sobre líneas ordenadas por clave (orden de bytes). Salta claves duplicadas
// quedándose con la primera aparición, igual en ambos lados, para que el resultado sea
// determinista entre corridas.
struct SortedCursor<'a> {
	reader: &'a mut dyn LineReader,
	side: &'static str,
	line: Vec<u8>,
	scratch: Vec<u8>,
	key_len: usize,
	previous_key: Option<Vec<u8>>,
	done: bool,
	duplicates: u64,
}

impl<'a> SortedCursor<'a> {
	fn new(reader: &'a mut dyn LineReader, side: &'static str) -> Self {
		Self { reader, side, line: Vec::new(), scratch: Vec::new(), key_len: 0, previous_key: None, done: false, duplicates: 0 }
	}

	fn advance(&mut self) -> Result<(), DiffError> {
		loop {
			if !self.reader.read_line(&mut self.scratch)? {
				self.done = true;
				return Ok(());
			}
			if self.scratch.is_empty() {
				continue;
			}
			let key = row_key(&self.scratch);
			if let Some(previous) = &mut self.previous_key {
				if key == previous.as_slice() {
					self.duplicates += 1;
					continue;
				}
				if key < previous.as_slice() {
					return Err(DiffError::Unsorted {
						side: self.side,
						previous_key: String::from_utf8_lossy(previous).into_owned(),
						key: String::from_utf8_lossy(key).into_owned(),
					});
				}
				previous.clear();
				previous.extend_from_slice(key);
			} else {
				self.previous_key = Some(key.to_vec());
			}
			self.key_len = key.len();
			std::mem::swap(&mut self.line, &mut self.scratch);
			return Ok(());
		}
	}

	fn key(&self) -> Option<&[u8]> {
		(!self.done).then(|| &self.line[..self.key_len])
	}
}

// Merge-join de dos snapshots ordenados por clave: emite upsert para filas nuevas o
// cambiadas y delete para claves que desaparecieron. Memoria O(línea), no O(snapshot).
/// # Errors
/// Falla si un lado no está ordenado, si falla la lectura o si falla un sink.
pub fn diff_sorted_snapshots<S: BuildHasher>(
	base: &mut dyn LineReader,
	next: &mut dyn LineReader,
	// Claves que se re-emiten como upsert aunque no hayan cambiado (filas que la BD rechazó antes).
	force_upsert_keys: &HashSet<Vec<u8>, S>,
	mut on_upsert: impl FnMut(&[u8]) -> anyhow::Result<()>,
	mut on_delete: impl FnMut(&[u8]) -> anyhow::Result<()>,
) -> Result<DiffStats, DiffError> {
	let mut base = SortedCursor::new(base, "base");
	let mut next = SortedCursor::new(next, "next");
	let mut stats = DiffStats::default();

	base.advance()?;
	next.advance()?;

	loop {
		let order = match (base.key(), next.key()) {
			(None, None) => break,
			(Some(base_key), Some(next_key)) => base_key.cmp(next_key),
			(Some(_), None) => Ordering::Less,
			(None, Some(_)) => Ordering::Greater,
		};
		match order {
			Ordering::Less => {
				stats.deletes += 1;
				on_delete(&base.line[..base.key_len]).map_err(DiffError::Sink)?;
				base.advance()?;
			}
			Ordering::Greater => {
				stats.upserts += 1;
				on_upsert(&next.line).map_err(DiffError::Sink)?;
				next.advance()?;
			}
			Ordering::Equal => {
				if base.line != next.line || force_upsert_keys.contains(&next.line[..next.key_len]) {
					stats.upserts += 1;
					on_upsert(&next.line).map_err(DiffError::Sink)?;
				} else {
					stats.unchanged += 1;
				}
				base.advance()?;
				next.advance()?;
			}
		}
	}

	stats.base_duplicates = base.duplicates;
	stats.next_duplicates = next.duplicates;
	Ok(stats)
}
