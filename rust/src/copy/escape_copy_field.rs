// Escapa un campo para COPY text format. Además de backslash/tab/newline/CR escapa
// \b \f \v porque así los emite `COPY ... TO STDOUT`: el diff compara filas del
// snapshot contra volcados de la BD byte a byte.
pub fn push_escaped_copy_field(value: &str, out: &mut String) {
	for c in value.chars() {
		match c {
			'\\' => out.push_str("\\\\"),
			'\t' => out.push_str("\\t"),
			'\n' => out.push_str("\\n"),
			'\r' => out.push_str("\\r"),
			'\u{08}' => out.push_str("\\b"),
			'\u{0C}' => out.push_str("\\f"),
			'\u{0B}' => out.push_str("\\v"),
			_ => out.push(c),
		}
	}
}
