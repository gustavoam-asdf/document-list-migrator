use unicode_normalization::UnicodeNormalization;

use crate::text::js_whitespace::{collapse_js_whitespace, js_trim};

const LEGAL_FORMS: [(&str, &str); 5] = [
	("SOCIEDAD ANONIMA CERRADA", "SAC"),
	("SOCIEDAD ANONIMA ABIERTA", "SAA"),
	("SOCIEDAD ANONIMA", "SA"),
	("SOCIEDAD COMERCIAL DE RESPONSABILIDAD LIMITADA", "SRL"),
	("EMPRESA INDIVIDUAL DE RESPONSABILIDAD LIMITADA", "EIRL"),
];

fn comparable_name(name: &str) -> String {
	let unaccented: String = name.nfd().filter(|c| !('\u{0300}'..='\u{036F}').contains(c)).collect();
	let mut folded = String::with_capacity(unaccented.len());
	collapse_js_whitespace(&unaccented.to_uppercase(), &mut folded);
	for (full_form, abbreviation) in LEGAL_FORMS {
		folded = folded.replace(full_form, abbreviation);
	}
	folded.retain(|c| c.is_ascii_uppercase() || c.is_ascii_digit());
	folded
}

// Rango de cada guion (`/ ?-+ ?/g`), de izquierda a derecha y sin solaparse.
fn dash_ranges(value: &str) -> impl Iterator<Item = (usize, usize)> + '_ {
	let bytes = value.as_bytes();
	let mut index = 0;
	std::iter::from_fn(move || {
		while index < bytes.len() {
			let starts_with_space = bytes[index] == b' ' && bytes.get(index + 1) == Some(&b'-');
			if bytes[index] != b'-' && !starts_with_space {
				index += 1;
				continue;
			}
			let start = index;
			let mut end = index + usize::from(starts_with_space);
			while bytes.get(end) == Some(&b'-') {
				end += 1;
			}
			if bytes.get(end) == Some(&b' ') {
				end += 1;
			}
			index = end;
			return Some((start, end));
		}
		None
	})
}

// SUNAT publica muchas razones sociales como "X SOCIEDAD ANONIMA CERRADA - X S.A.C.":
// la misma denominación completa y abreviada. Se conserva la completa (la más larga).
// Solo se colapsa si ambas partes son el mismo nombre; "X S.A.C. - SIGLA" queda intacto.
// Se prueba cada guion porque el propio nombre puede tenerlos ("T - EDUCA S.A.C.").
#[must_use]
pub fn collapse_repeated_razon_social(razon_social: &str) -> &str {
	for (start, end) in dash_ranges(razon_social) {
		let left = js_trim(&razon_social[..start]);
		let right = js_trim(&razon_social[end..]);
		if !left.is_empty() && !right.is_empty() && comparable_name(left) == comparable_name(right) {
			return if right.chars().count() > left.chars().count() { right } else { left };
		}
	}
	razon_social
}
