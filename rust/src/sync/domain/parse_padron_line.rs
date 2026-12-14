use crate::copy::escape_copy_field::push_escaped_copy_field;
use crate::sync::domain::collapse_repeated_razon_social::collapse_repeated_razon_social;
use crate::text::js_whitespace::{collapse_js_whitespace, js_trim};

#[derive(Debug, PartialEq, Eq)]
pub enum ParseOutcome {
	// La fila COPY-text quedó en el buffer de salida.
	Row,
	Reject(&'static str),
	Skip,
}

const ANULADO_MARKER: &str = "|ANULACION - ERROR SU|";
const COPY_NULL: &str = "\\N";

// Buffers reutilizados entre líneas: el padrón tiene ~18M.
#[derive(Default)]
pub struct PadronLineParser {
	collapsed: String,
	cleaned: String,
}

impl PadronLineParser {
	// Fila de PersonaNatural en formato COPY-text: dni, nombreCompleto.
	pub fn parse_dni_line(&mut self, line: &str, out: &mut String) -> ParseOutcome {
		out.clear();
		// SUNAT codifica a las personas naturales como RUCs que empiezan con "10".
		if !line.starts_with("10") || line.contains(ANULADO_MARKER) {
			return ParseOutcome::Skip;
		}
		let Some(first_pipe) = line.find('|') else {
			return ParseOutcome::Reject("no pipe separator");
		};
		let Some(second_pipe) = line[first_pipe + 1..].find('|').map(|i| i + first_pipe + 1) else {
			return ParseOutcome::Reject("only one pipe separator");
		};

		let ruc = js_trim(&line[..first_pipe]);
		collapse_js_whitespace(js_trim(&line[first_pipe + 1..second_pipe]), &mut self.collapsed);
		let nombre = self.collapsed.as_str();

		if ruc.is_empty() {
			return ParseOutcome::Reject("empty ruc");
		}
		if nombre.is_empty() || nombre == "-" {
			return ParseOutcome::Reject("empty nombre");
		}
		let ruc_chars: Vec<(usize, char)> = ruc.char_indices().collect();
		if ruc_chars.len() < 4 {
			return ParseOutcome::Reject("ruc too short to extract dni");
		}

		let dni = &ruc[ruc_chars[2].0..ruc_chars[ruc_chars.len() - 1].0];
		push_escaped_copy_field(dni, out);
		out.push('\t');
		push_escaped_copy_field(nombre, out);
		ParseOutcome::Row
	}

	// Fila de PersonaJuridica en formato COPY-text. Orden de columnas: ruc, razonSocial,
	// estado, condicionDomicilio, tipoVia, nombreVia, codigoZona, tipoZona, numero,
	// interior, lote, departamento, manzana, kilometro, codigoUbigeo.
	pub fn parse_ruc_line(&mut self, line: &str, out: &mut String) -> ParseOutcome {
		out.clear();
		if line.contains(ANULADO_MARKER) {
			return ParseOutcome::Skip;
		}

		self.clean_ruc_line(line);
		let mut fields = [None::<&str>; 15];
		for (slot, raw) in fields.iter_mut().zip(self.cleaned.split('|')) {
			let value = js_trim(raw);
			*slot = (!value.is_empty()).then_some(value);
		}
		let [
			ruc,
			razon_social,
			estado,
			condicion_domicilio,
			ubigeo,
			tipo_via,
			nombre_via,
			codigo_zona,
			tipo_zona,
			numero,
			interior,
			lote,
			departamento,
			manzana,
			kilometro,
		] = fields;

		let Some(ruc) = ruc else {
			return ParseOutcome::Reject("empty ruc");
		};
		let Some(razon_social) = razon_social else {
			return ParseOutcome::Reject("empty razonSocial");
		};
		let Some(estado) = estado else {
			return ParseOutcome::Reject("empty estado");
		};

		// `\N` es el NULL de COPY-text. Para RUC "10*" (persona natural) la dirección va NULL.
		let is_persona_juridica = !ruc.starts_with("10");
		push_escaped_copy_field(ruc, out);
		out.push('\t');
		push_escaped_copy_field(collapse_repeated_razon_social(razon_social), out);
		out.push('\t');
		push_escaped_copy_field(estado, out);
		out.push('\t');
		push_escaped_copy_field(condicion_domicilio.unwrap_or("NO HABIDO"), out);
		for address_field in
			[tipo_via, nombre_via, codigo_zona, tipo_zona, numero, interior, lote, departamento, manzana, kilometro, ubigeo]
		{
			out.push('\t');
			match address_field {
				Some(value) if is_persona_juridica => push_escaped_copy_field(value, out),
				_ => out.push_str(COPY_NULL),
			}
		}
		ParseOutcome::Row
	}

	// El escape de backslash a `\\` y su reversión `\\|` → `-` preservan los `-`
	// literales dentro de un campo mientras `|-+` (campo con solo guiones) queda vacío.
	fn clean_ruc_line(&mut self, line: &str) {
		collapse_js_whitespace(js_trim(line), &mut self.collapsed);
		let escaped = self.collapsed.replace('\\', "\\\\");

		self.cleaned.clear();
		let mut chars = escaped.chars().peekable();
		while let Some(c) = chars.next() {
			self.cleaned.push(c);
			if c == '|' {
				while chars.peek() == Some(&'-') {
					chars.next();
				}
			}
		}
		let without_trailing_pipes = self.cleaned.trim_end_matches('|').len();
		self.cleaned.truncate(without_trailing_pipes);
		if self.cleaned.contains("\\\\|") {
			self.cleaned = self.cleaned.replace("\\\\|", "-");
		}
	}
}
