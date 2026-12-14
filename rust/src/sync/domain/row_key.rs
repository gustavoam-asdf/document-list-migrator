// Las filas de snapshot están en formato COPY-text: la primera columna es la PK.
#[must_use]
pub fn row_key(line: &[u8]) -> &[u8] {
	match line.iter().position(|&b| b == b'\t') {
		Some(tab) => &line[..tab],
		None => line,
	}
}
