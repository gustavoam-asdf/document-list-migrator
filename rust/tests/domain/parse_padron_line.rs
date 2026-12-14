use document_list_migrator::sync::domain::parse_padron_line::{PadronLineParser, ParseOutcome};
use document_list_migrator::text::windows1252::decode_into;

fn padron_line(ruc: &str, nombre: &str) -> String {
	format!("{ruc}|{nombre}|ACTIVO|HABIDO|150101|AV.|LIMA|-|-|123|-|-|-|-|-|")
}

fn parse_dni(line: &str) -> (ParseOutcome, String) {
	let mut row = String::new();
	let outcome = PadronLineParser::default().parse_dni_line(line, &mut row);
	(outcome, row)
}

fn parse_ruc(line: &str) -> (ParseOutcome, String) {
	let mut row = String::new();
	let outcome = PadronLineParser::default().parse_ruc_line(line, &mut row);
	(outcome, row)
}

#[test]
fn dni_extrae_el_dni_de_un_ruc_de_persona_natural() {
	assert_eq!(parse_dni(&padron_line("10456789012", "PEREZ  GOMEZ JUAN")), (ParseOutcome::Row, "45678901\tPEREZ GOMEZ JUAN".to_owned()));
}

#[test]
fn dni_ignora_los_ruc_que_no_son_de_persona_natural() {
	assert_eq!(parse_dni(&padron_line("20123456789", "EMPRESA SAC")).0, ParseOutcome::Skip);
}

#[test]
fn dni_ignora_las_filas_anuladas_por_error_de_sunat() {
	assert_eq!(parse_dni("10456789012|ANULACION - ERROR SU|...").0, ParseOutcome::Skip);
}

#[test]
fn ruc_persona_juridica_campos_con_solo_guiones_quedan_null_y_el_ubigeo_va_al_final() {
	assert_eq!(
		parse_ruc(&padron_line("20123456789", "EMPRESA SAC")),
		(
			ParseOutcome::Row,
			"20123456789\tEMPRESA SAC\tACTIVO\tHABIDO\tAV.\tLIMA\t\\N\t\\N\t123\t\\N\t\\N\t\\N\t\\N\t\\N\t150101".to_owned()
		)
	);
}

#[test]
fn ruc_persona_natural_toda_la_direccion_va_null() {
	let expected = format!("10456789012\tPEREZ GOMEZ JUAN\tACTIVO\tHABIDO{}", "\t\\N".repeat(11));

	assert_eq!(parse_ruc(&padron_line("10456789012", "PEREZ GOMEZ JUAN")), (ParseOutcome::Row, expected));
}

#[test]
fn ruc_razon_social_repetida_queda_la_completa() {
	let (outcome, row) = parse_ruc(&padron_line("20123456789", "PLASTICOS REY SOCIEDAD ANONIMA CERRADA - PLASTICOS REY S.A.C."));

	assert_eq!(outcome, ParseOutcome::Row);
	assert!(row.starts_with("20123456789\tPLASTICOS REY SOCIEDAD ANONIMA CERRADA\tACTIVO\t"), "{row}");
}

#[test]
fn ruc_rechaza_filas_sin_razon_social() {
	assert_eq!(parse_ruc("20123456789|-|ACTIVO|HABIDO|").0, ParseOutcome::Reject("empty razonSocial"));
}

#[test]
fn el_padron_se_decodifica_como_windows_1252_igual_que_text_decoder_latin1() {
	let mut text = String::new();

	decode_into(&[0x93, b'A', 0x94, b' ', 0xD1, 0xA0, 0x80], &mut text);

	assert_eq!(text, "\u{201C}A\u{201D} Ñ\u{A0}€");
}

#[test]
fn el_espacio_duro_cuenta_como_espacio_al_limpiar_la_linea() {
	let (_, row) = parse_ruc(&padron_line("20123456789", "EMPRESA\u{A0}\u{A0}SAC"));

	assert!(row.starts_with("20123456789\tEMPRESA SAC\t"), "{row}");
}
