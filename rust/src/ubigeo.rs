use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::Instant;

use anyhow::{Context, bail};
use deadpool_postgres::Pool;
use regex::Regex;

use crate::text::windows1252::decode_into;

// Catálogo de ubigeos de INEI SISCONCODE. Público y alcanzable desde AWS. Se sirve por TLS
// con un cert no verificable en :8443 y el HTML es latin1. Los códigos coinciden con los
// de SUNAT salvo 9 distritos que INEI renumeró; el padrón sigue con los viejos.
const BASE: &str = "https://webapp.inei.gob.pe:8443/sisconcode";
const UPSERT_BATCH: usize = 500;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UbigeoRow {
	pub codigo: String,
	pub region: String,
	pub provincia: String,
	pub distrito: String,
}

// Distritos que SUNAT mantiene con códigos viejos (INEI los movió a provincias nuevas).
const SUNAT_DIVERGENT: [(&str, &str, &str, &str); 9] = [
	("090708", "HUANCAVELICA", "TAYACAJA", "HUANDO"),
	("160109", "LORETO", "MAYNAS", "PUTUMAYO"),
	("160111", "LORETO", "MAYNAS", "YAQUERANA"),
	("160114", "LORETO", "MAYNAS", "TENIENTE MANUEL CLAVERO"),
	("160203", "LORETO", "ALTO AMAZONAS", "BARRANCA"),
	("160204", "LORETO", "ALTO AMAZONAS", "CAHUAPANAS"),
	("160207", "LORETO", "ALTO AMAZONAS", "MANSERICHE"),
	("160208", "LORETO", "ALTO AMAZONAS", "MORONA"),
	("160209", "LORETO", "ALTO AMAZONAS", "PASTAZA"),
];

static VERSION_OPTION: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"<option value="(\d+-\d+)"[^>]*>(\d{4})"#).expect("regex válida"));
static TREE_LINE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(\d{2}|\d{4}|\d{6})\s+([^<]+)").expect("regex válida"));

async fn fetch_latin1(request: reqwest::RequestBuilder) -> anyhow::Result<String> {
	let response = request.send().await?.error_for_status()?;
	let mut text = String::new();
	decode_into(&response.bytes().await?, &mut text);
	Ok(text)
}

// La versión más reciente del catálogo (p. ej. "8-1" para 2025), en vez de fijarla.
async fn detect_version(client: &reqwest::Client) -> anyhow::Result<String> {
	let html = fetch_latin1(
		client
			.post(format!("{BASE}/proyecto/loadModuloBusqueda.htm"))
			.header("content-type", "application/x-www-form-urlencoded")
			.body("proyectoId=3&versionId=1&tipoCategoriaId=1"),
	)
	.await?;
	VERSION_OPTION
		.captures_iter(&html)
		.filter_map(|captures| Some((captures[2].parse::<u32>().ok()?, captures[1].to_owned())))
		.max_by_key(|(year, _)| *year)
		.map(|(_, id)| id)
		.context("no ubigeo versions found in SISCONCODE response")
}

// El árbol llega como líneas "<indent>CODE Nombre", CODE de 2 (dpto), 4 (provincia) o 6
// (distrito) dígitos, repetidos a lo largo del árbol: vale la primera aparición.
pub fn parse_tree(html: &str) -> Vec<UbigeoRow> {
	let mut levels: [HashMap<String, String>; 3] = Default::default();
	let mut district_order = Vec::new();
	for raw in html.split('\n') {
		let Some(captures) = TREE_LINE.captures(raw.trim_start()) else {
			continue;
		};
		let code = captures[1].to_owned();
		let name = captures[2].trim().to_uppercase();
		if name.is_empty() {
			continue;
		}
		let level = code.len() / 2 - 1;
		if !levels[level].contains_key(&code) {
			if level == 2 {
				district_order.push(code.clone());
			}
			levels[level].insert(code, name);
		}
	}

	let [regions, provinces, districts] = &levels;
	let mut rows: Vec<UbigeoRow> = district_order
		.iter()
		.filter_map(|codigo| {
			Some(UbigeoRow {
				codigo: codigo.clone(),
				region: regions.get(&codigo[..2])?.clone(),
				provincia: provinces.get(&codigo[..4])?.clone(),
				distrito: districts.get(codigo)?.clone(),
			})
		})
		.collect();
	for (codigo, region, provincia, distrito) in SUNAT_DIVERGENT {
		let row = UbigeoRow { codigo: codigo.into(), region: region.into(), provincia: provincia.into(), distrito: distrito.into() };
		match rows.iter_mut().find(|existing| existing.codigo == codigo) {
			Some(existing) => *existing = row,
			None => rows.push(row),
		}
	}
	rows
}

/// # Errors
/// Falla si INEI no responde o no devuelve ubigeos.
pub async fn fetch_ubigeos() -> anyhow::Result<Vec<UbigeoRow>> {
	let client = reqwest::Client::builder().danger_accept_invalid_certs(true).build()?;
	let version = detect_version(&client).await?;
	println!("[ubigeo] INEI SISCONCODE version {version}");
	let html = fetch_latin1(client.get(format!(
		"{BASE}/ubigeo/listaBusquedaUbigeoPorUbicacionGeografica.htm?versionCategoriaPK={version}&nivel=1&strVersion=X&strDpto=TODOS&strProv=TODOS&strDist=TODOS&flagDpto=&flagProv=&flagDist="
	)))
	.await?;
	let rows = parse_tree(&html);
	if rows.is_empty() {
		bail!("SISCONCODE no devolvió ubigeos");
	}
	Ok(rows)
}

/// # Errors
/// Falla si la consulta falla.
pub async fn count_ubigeos(pool: &Pool) -> anyhow::Result<i64> {
	let client = pool.get().await?;
	Ok(client.query_one(r#"SELECT count(*) AS count FROM "Ubigeo""#, &[]).await?.try_get("count")?)
}

/// # Errors
/// Falla si un upsert falla.
pub async fn refresh_ubigeo_table(pool: &Pool, rows: &[UbigeoRow]) -> anyhow::Result<()> {
	let start = Instant::now();
	let client = pool.get().await?;
	for batch in rows.chunks(UPSERT_BATCH) {
		let column = |field: fn(&UbigeoRow) -> &str| batch.iter().map(|row| field(row).to_owned()).collect::<Vec<String>>();
		let (codigos, regiones, provincias, distritos) =
			(column(|r| &r.codigo), column(|r| &r.region), column(|r| &r.provincia), column(|r| &r.distrito));
		client
			.execute(
				r#"INSERT INTO "Ubigeo" (codigo, region, provincia, distrito)
				SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[])
				ON CONFLICT (codigo) DO UPDATE SET
					region = excluded.region,
					provincia = excluded.provincia,
					distrito = excluded.distrito,
					"updatedAt" = now()"#,
				&[&codigos, &regiones, &provincias, &distritos],
			)
			.await?;
	}
	println!("[primary] Ubigeo refreshed: {} rows upserted in {}ms", rows.len(), start.elapsed().as_millis());
	Ok(())
}
