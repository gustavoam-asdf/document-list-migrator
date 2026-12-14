import { describe, expect, test } from "bun:test"

import { collapseRepeatedRazonSocial } from "../../../src/sync/domain/collapseRepeatedRazonSocial"

describe("collapseRepeatedRazonSocial", () => {
	test("denominación completa y abreviada del mismo nombre: queda la completa", () => {
		expect(collapseRepeatedRazonSocial("PLASTICOS REY SOCIEDAD ANONIMA CERRADA - PLASTICOS REY S.A.C.")).toBe(
			"PLASTICOS REY SOCIEDAD ANONIMA CERRADA",
		)
	})

	test.each([
		["CRESKO SOCIEDAD ANONIMA - CRESKO S.A.", "CRESKO SOCIEDAD ANONIMA"],
		["ANDES SOCIEDAD ANONIMA ABIERTA - ANDES S.A.A.", "ANDES SOCIEDAD ANONIMA ABIERTA"],
		[
			"CAPAES SOCIEDAD COMERCIAL DE RESPONSABILIDAD LIMITADA - CAPAES S.R.L.",
			"CAPAES SOCIEDAD COMERCIAL DE RESPONSABILIDAD LIMITADA",
		],
		[
			"SUSAN TRADING EMPRESA INDIVIDUAL DE RESPONSABILIDAD LIMITADA - SUSAN TRADING E.I.R.L.",
			"SUSAN TRADING EMPRESA INDIVIDUAL DE RESPONSABILIDAD LIMITADA",
		],
	])("cubre cada forma societaria: %s", (razonSocial, expected) => {
		expect(collapseRepeatedRazonSocial(razonSocial)).toBe(expected)
	})

	test("tolera guion sin espacios, abreviatura sin puntos y tildes distintas", () => {
		expect(collapseRepeatedRazonSocial("AYS SOCIEDAD ANÓNIMA CERRADA EN LIQUIDACION-AYS SAC EN LIQUIDACIÓN")).toBe(
			"AYS SOCIEDAD ANÓNIMA CERRADA EN LIQUIDACION",
		)
	})

	test("conserva la completa aunque venga a la derecha", () => {
		expect(collapseRepeatedRazonSocial("PUNTO GRUPAL SAC - PUNTO GRUPAL SOCIEDAD ANONIMA CERRADA")).toBe(
			"PUNTO GRUPAL SOCIEDAD ANONIMA CERRADA",
		)
	})

	test("respeta los guiones que forman parte del nombre", () => {
		expect(collapseRepeatedRazonSocial("T - EDUCA SOCIEDAD ANONIMA CERRADA - T - EDUCA S.A.C.")).toBe(
			"T - EDUCA SOCIEDAD ANONIMA CERRADA",
		)
	})

	test.each([
		"ALIMENTOS SANMARTINENSES SOCIEDAD ANONIMA CERRADA - ALISAMCORP",
		"FYRE BUSINESS E.I.R.L. - FYRE E.I.R.L.",
		"ASOCIACION ANGEMI - UNIENDO CORAZONES",
		"COMUNI - K - T E.I.R.L.",
		"EMPRESA SAC",
	])("deja intacto lo que no es el mismo nombre repetido: %s", razonSocial => {
		expect(collapseRepeatedRazonSocial(razonSocial)).toBe(razonSocial)
	})
})
