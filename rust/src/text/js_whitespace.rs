// `\s` y `trim()` de JavaScript: la limpieza de líneas replica byte a byte la del
// migrador en TypeScript, y el diff compara filas contra snapshots que él generó.
#[must_use]
pub fn is_js_whitespace(c: char) -> bool {
	matches!(
		c,
		'\t' | '\n' | '\u{0B}' | '\u{0C}' | '\r' | ' ' | '\u{A0}' | '\u{1680}' | '\u{2000}'
			..='\u{200A}' | '\u{2028}' | '\u{2029}' | '\u{202F}' | '\u{205F}' | '\u{3000}' | '\u{FEFF}'
	)
}

pub fn js_trim(value: &str) -> &str {
	value.trim_matches(is_js_whitespace)
}

// `value.replace(/\s+/g, " ")`.
pub fn collapse_js_whitespace(value: &str, out: &mut String) {
	out.clear();
	let mut in_run = false;
	for c in value.chars() {
		if is_js_whitespace(c) {
			if !in_run {
				out.push(' ');
				in_run = true;
			}
		} else {
			out.push(c);
			in_run = false;
		}
	}
}
