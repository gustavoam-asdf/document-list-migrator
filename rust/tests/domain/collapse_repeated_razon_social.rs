use document_list_migrator::sync::domain::collapse_repeated_razon_social::collapse_repeated_razon_social;

#[test]
fn denominacion_completa_y_abreviada_del_mismo_nombre_queda_la_completa() {
	assert_eq!(
		collapse_repeated_razon_social("PLASTICOS REY SOCIEDAD ANONIMA CERRADA - PLASTICOS REY S.A.C."),
		"PLASTICOS REY SOCIEDAD ANONIMA CERRADA"
	);
}

#[test]
fn cubre_cada_forma_societaria() {
	let cases = [
		("CRESKO SOCIEDAD ANONIMA - CRESKO S.A.", "CRESKO SOCIEDAD ANONIMA"),
		("ANDES SOCIEDAD ANONIMA ABIERTA - ANDES S.A.A.", "ANDES SOCIEDAD ANONIMA ABIERTA"),
		("CAPAES SOCIEDAD COMERCIAL DE RESPONSABILIDAD LIMITADA - CAPAES S.R.L.", "CAPAES SOCIEDAD COMERCIAL DE RESPONSABILIDAD LIMITADA"),
		(
			"SUSAN TRADING EMPRESA INDIVIDUAL DE RESPONSABILIDAD LIMITADA - SUSAN TRADING E.I.R.L.",
			"SUSAN TRADING EMPRESA INDIVIDUAL DE RESPONSABILIDAD LIMITADA",
		),
	];
	for (razon_social, expected) in cases {
		assert_eq!(collapse_repeated_razon_social(razon_social), expected, "{razon_social}");
	}
}

#[test]
fn tolera_guion_sin_espacios_abreviatura_sin_puntos_y_tildes_distintas() {
	assert_eq!(
		collapse_repeated_razon_social("AYS SOCIEDAD ANÓNIMA CERRADA EN LIQUIDACION-AYS SAC EN LIQUIDACIÓN"),
		"AYS SOCIEDAD ANÓNIMA CERRADA EN LIQUIDACION"
	);
}

#[test]
fn conserva_la_completa_aunque_venga_a_la_derecha() {
	assert_eq!(
		collapse_repeated_razon_social("PUNTO GRUPAL SAC - PUNTO GRUPAL SOCIEDAD ANONIMA CERRADA"),
		"PUNTO GRUPAL SOCIEDAD ANONIMA CERRADA"
	);
}

#[test]
fn respeta_los_guiones_que_forman_parte_del_nombre() {
	assert_eq!(
		collapse_repeated_razon_social("T - EDUCA SOCIEDAD ANONIMA CERRADA - T - EDUCA S.A.C."),
		"T - EDUCA SOCIEDAD ANONIMA CERRADA"
	);
}

#[test]
fn deja_intacto_lo_que_no_es_el_mismo_nombre_repetido() {
	for razon_social in [
		"ALIMENTOS SANMARTINENSES SOCIEDAD ANONIMA CERRADA - ALISAMCORP",
		"FYRE BUSINESS E.I.R.L. - FYRE E.I.R.L.",
		"ASOCIACION ANGEMI - UNIENDO CORAZONES",
		"COMUNI - K - T E.I.R.L.",
		"EMPRESA SAC",
	] {
		assert_eq!(collapse_repeated_razon_social(razon_social), razon_social);
	}
}
