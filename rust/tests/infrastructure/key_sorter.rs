use std::path::PathBuf;

use document_list_migrator::sync::infrastructure::key_sorter::KeySorter;
use document_list_migrator::sync::infrastructure::sort_settings::SortSettings;

// Directorio propio por test: corren en paralelo.
fn work_dir(name: &str) -> PathBuf {
	let dir = std::env::temp_dir().join(format!("dlm-key-sorter-{}-{name}", std::process::id()));
	std::fs::remove_dir_all(&dir).ok();
	std::fs::create_dir_all(&dir).unwrap();
	dir
}

fn sort_rows(name: &str, rows: &[String], buffer_bytes: usize) -> (Vec<String>, usize) {
	let dir = work_dir(name);
	let mut sorter = KeySorter::new(&dir.join("tmp"), &SortSettings { buffer_bytes });
	for row in rows {
		sorter.push(row.as_bytes()).unwrap();
	}
	let output = dir.join("sorted.tsv");
	let runs = sorter.finish(&output).unwrap();
	let lines = std::fs::read_to_string(&output).unwrap().lines().map(str::to_owned).collect();
	std::fs::remove_dir_all(&dir).unwrap();
	(lines, runs)
}

// Lo que haría `LC_ALL=C sort -s -t'\t' -k1,1`: orden de bytes de la clave, estable.
fn stable_sort_by_key(rows: &[String]) -> Vec<String> {
	let mut expected = rows.to_vec();
	expected.sort_by(|a, b| a.split('\t').next().unwrap().as_bytes().cmp(b.split('\t').next().unwrap().as_bytes()));
	expected
}

#[test]
fn ordena_por_clave_aunque_las_filas_no_quepan_en_memoria() {
	let mut seed = 20_261_214u64;
	let rows: Vec<String> = (0..3000)
		.map(|i| {
			seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
			format!("{}\tfila {i}", 20_100_000_000 + (seed >> 40) % 5000)
		})
		.collect();

	let (sorted, runs) = sort_rows("varios-tramos", &rows, 8 * 1024);

	assert!(runs > 5, "se esperaban varios tramos, hubo {runs}");
	assert_eq!(sorted, stable_sort_by_key(&rows));
}

#[test]
fn a_igual_clave_conserva_el_orden_de_llegada_entre_tramos() {
	let rows: Vec<String> = (0..200).map(|i| format!("{}\tllegada {i}", ["20100066603", "10094040521"][i % 2])).collect();

	let (sorted, _) = sort_rows("duplicados", &rows, 1024);

	assert_eq!(sorted, stable_sort_by_key(&rows));
}

#[test]
fn una_clave_que_es_prefijo_de_otra_va_antes() {
	let rows = ["1234567890\tb", "12\tc", "123456789\td", "120\te", "1234567891\tf", "12345678\tg", "1\th"].map(str::to_owned);

	let (sorted, _) = sort_rows("prefijos", &rows, 1 << 20);

	assert_eq!(sorted, ["1\th", "12\tc", "120\te", "12345678\tg", "123456789\td", "1234567890\tb", "1234567891\tf"]);
}

#[test]
fn sin_filas_deja_un_archivo_vacio() {
	let (sorted, _) = sort_rows("vacio", &[], 1 << 20);

	assert_eq!(sorted, Vec::<String>::new());
}
