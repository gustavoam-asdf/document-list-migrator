use std::sync::Arc;

use crate::sync::application::sync_interrupted::SyncInterrupted;
use crate::sync::domain::entity::DeltaStream;

pub type StopReason = Arc<dyn Fn() -> Option<String> + Send + Sync>;

// Agrupa el delta en lotes y salta los items ya confirmados en una corrida anterior:
// el diff es determinista, así que son los primeros `already_applied` de su stream.
pub struct ResumableBatcher<F>
where
	F: FnMut(DeltaStream, Vec<Vec<u8>>) -> anyhow::Result<()>,
{
	stream: DeltaStream,
	skip_remaining: u64,
	skipped: u64,
	batch_size: usize,
	buffer: Vec<Vec<u8>>,
	stop_reason: StopReason,
	flush_to: F,
}

impl<F> ResumableBatcher<F>
where
	F: FnMut(DeltaStream, Vec<Vec<u8>>) -> anyhow::Result<()>,
{
	pub fn new(stream: DeltaStream, already_applied: u64, batch_size: usize, stop_reason: StopReason, flush_to: F) -> Self {
		Self {
			stream,
			skip_remaining: already_applied,
			skipped: already_applied,
			batch_size: batch_size.max(1),
			buffer: Vec::new(),
			stop_reason,
			flush_to,
		}
	}

	/// # Errors
	/// Falla si el lote lleno no se pudo entregar o hay una señal de parada.
	pub fn push(&mut self, item: &[u8]) -> anyhow::Result<()> {
		if self.skip_remaining > 0 {
			self.skip_remaining -= 1;
			return Ok(());
		}
		self.buffer.push(item.to_vec());
		if self.buffer.len() >= self.batch_size {
			self.flush()?;
		}
		Ok(())
	}

	/// # Errors
	/// Falla con `SyncInterrupted` si hay una señal de parada, o si el lote no se pudo entregar.
	pub fn flush(&mut self) -> anyhow::Result<()> {
		if self.buffer.is_empty() {
			return Ok(());
		}
		if let Some(reason) = (self.stop_reason)() {
			return Err(SyncInterrupted(reason).into());
		}
		let items = std::mem::take(&mut self.buffer);
		(self.flush_to)(self.stream, items)
	}

	pub fn skipped(&self) -> u64 {
		self.skipped
	}
}
