use std::collections::VecDeque;
use std::io;

use document_list_migrator::sync::domain::line_reader::{BoxLineReader, LineReader};

// Doble de un archivo de snapshot: entrega las líneas dadas, en orden.
pub struct VecLineReader {
	lines: VecDeque<String>,
}

impl LineReader for VecLineReader {
	fn read_line(&mut self, buf: &mut Vec<u8>) -> io::Result<bool> {
		buf.clear();
		match self.lines.pop_front() {
			Some(line) => {
				buf.extend_from_slice(line.as_bytes());
				Ok(true)
			}
			None => Ok(false),
		}
	}
}

pub fn lines<S: AsRef<str>>(lines: &[S]) -> BoxLineReader {
	Box::new(VecLineReader { lines: lines.iter().map(|line| line.as_ref().to_owned()).collect() })
}
