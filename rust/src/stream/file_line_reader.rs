use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

use crate::sync::domain::line_reader::LineReader;

const READ_BUFFER_BYTES: usize = 1024 * 1024;

pub struct FileLineReader {
	reader: BufReader<File>,
}

impl FileLineReader {
	/// # Errors
	/// Falla si no se puede abrir el archivo.
	pub fn open(path: &Path) -> io::Result<Self> {
		Ok(Self { reader: BufReader::with_capacity(READ_BUFFER_BYTES, File::open(path)?) })
	}
}

impl LineReader for FileLineReader {
	fn read_line(&mut self, buf: &mut Vec<u8>) -> io::Result<bool> {
		buf.clear();
		if self.reader.read_until(b'\n', buf)? == 0 {
			return Ok(false);
		}
		if buf.last() == Some(&b'\n') {
			buf.pop();
		}
		Ok(true)
	}
}
