// El padrón es latin1, pero `TextDecoder("latin1")` (WHATWG, lo que usaba el migrador en
// Bun) decodifica como windows-1252: 0x80–0x9F son “ ” € … y no controles C1. El padrón
// los trae (comillas tipográficas en razones sociales) y las filas deben salir idénticas.
const HIGH_C1: [char; 32] = [
	'\u{20AC}', '\u{0081}', '\u{201A}', '\u{0192}', '\u{201E}', '\u{2026}', '\u{2020}', '\u{2021}', '\u{02C6}', '\u{2030}', '\u{0160}',
	'\u{2039}', '\u{0152}', '\u{008D}', '\u{017D}', '\u{008F}', '\u{0090}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}', '\u{2022}',
	'\u{2013}', '\u{2014}', '\u{02DC}', '\u{2122}', '\u{0161}', '\u{203A}', '\u{0153}', '\u{009D}', '\u{017E}', '\u{0178}',
];

pub fn decode_into(bytes: &[u8], out: &mut String) {
	out.clear();
	for &byte in bytes {
		out.push(decode_byte(byte));
	}
}

fn decode_byte(byte: u8) -> char {
	match byte {
		0x80..=0x9F => HIGH_C1[usize::from(byte - 0x80)],
		_ => char::from(byte),
	}
}
