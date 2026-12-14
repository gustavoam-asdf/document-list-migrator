const LEGAL_FORMS: [RegExp, string][] = [
	[/SOCIEDAD ANONIMA CERRADA/g, "SAC"],
	[/SOCIEDAD ANONIMA ABIERTA/g, "SAA"],
	[/SOCIEDAD ANONIMA/g, "SA"],
	[/SOCIEDAD COMERCIAL DE RESPONSABILIDAD LIMITADA/g, "SRL"],
	[/EMPRESA INDIVIDUAL DE RESPONSABILIDAD LIMITADA/g, "EIRL"],
]

const DASH = / ?-+ ?/g

function comparableName(name: string): string {
	let folded = name
		.normalize("NFD")
		.replace(/[̀-ͯ]/g, "")
		.toUpperCase()
		.replace(/\s+/g, " ")
	for (const [fullForm, abbreviation] of LEGAL_FORMS) {
		folded = folded.replace(fullForm, abbreviation)
	}
	return folded.replace(/[^A-Z0-9]/g, "")
}

// SUNAT publica muchas razones sociales como "X SOCIEDAD ANONIMA CERRADA - X S.A.C.":
// la misma denominación completa y abreviada. Se conserva la completa (la más larga).
// Solo se colapsa si ambas partes son el mismo nombre; "X S.A.C. - SIGLA" queda intacto.
// Se prueba cada guion porque el propio nombre puede tenerlos ("T - EDUCA S.A.C.").
export function collapseRepeatedRazonSocial(razonSocial: string): string {
	for (const dash of razonSocial.matchAll(DASH)) {
		const left = razonSocial.slice(0, dash.index).trim()
		const right = razonSocial.slice(dash.index + dash[0].length).trim()
		if (left && right && comparableName(left) === comparableName(right)) {
			return right.length > left.length ? right : left
		}
	}
	return razonSocial
}
