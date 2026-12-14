// Parsea un padrón local (zip) y deja dni.tsv / ruc.tsv como lo haría una corrida, sin
// red ni BD: sirve para comparar byte a byte contra el migrador en TypeScript.
use std::path::PathBuf;
use std::time::Instant;

use document_list_migrator::sync::infrastructure::sort_settings::SortSettings;
use document_list_migrator::sync::infrastructure::sunat_snapshot_source::parse_padron_zip;

fn main() -> anyhow::Result<()> {
	let mut args = std::env::args().skip(1);
	let (Some(zip), Some(out_dir)) = (args.next(), args.next()) else {
		anyhow::bail!("uso: prepare_snapshot <padron.zip> <dir de salida>");
	};
	let out_dir = PathBuf::from(out_dir);
	std::fs::create_dir_all(&out_dir)?;
	let zip_copy = out_dir.join("padron.zip");
	std::fs::copy(&zip, &zip_copy)?;
	let start = Instant::now();
	let buffer_mb = std::env::var("SORT_BUFFER_MB").ok().and_then(|mb| mb.parse::<usize>().ok()).unwrap_or(256);
	let sort = SortSettings { buffer_bytes: buffer_mb * 1024 * 1024 };
	let prepared = parse_padron_zip("local", &zip_copy, &out_dir, &out_dir, &sort)?;
	println!("rows={:?} rejects={:?} en {} ms", prepared.rows, prepared.parse_rejects, start.elapsed().as_millis());
	Ok(())
}
