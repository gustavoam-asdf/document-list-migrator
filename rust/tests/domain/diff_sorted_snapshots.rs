use std::collections::HashSet;

use document_list_migrator::sync::domain::diff_sorted_snapshots::{DiffError, DiffStats, diff_sorted_snapshots};

use crate::vec_line_reader::lines;

struct Diff {
	upserts: Vec<String>,
	deletes: Vec<String>,
	stats: DiffStats,
}

fn diff(base: &[&str], next: &[&str], forced: &[&str]) -> Result<Diff, DiffError> {
	let forced: HashSet<Vec<u8>> = forced.iter().map(|key| key.as_bytes().to_vec()).collect();
	let (mut upserts, mut deletes) = (Vec::new(), Vec::new());
	let stats = diff_sorted_snapshots(
		lines(base).as_mut(),
		lines(next).as_mut(),
		&forced,
		|line| {
			upserts.push(String::from_utf8(line.to_vec())?);
			Ok(())
		},
		|key| {
			deletes.push(String::from_utf8(key.to_vec())?);
			Ok(())
		},
	)?;
	Ok(Diff { upserts, deletes, stats })
}

#[test]
fn emite_upsert_para_filas_nuevas_y_cambiadas_y_delete_para_las_que_desaparecen() {
	let result = diff(&["001\tANA", "002\tLUIS", "004\tEVA"], &["001\tANA", "002\tLUIS ALBERTO", "003\tSOL"], &[]).unwrap();

	assert_eq!(result.upserts, ["002\tLUIS ALBERTO", "003\tSOL"]);
	assert_eq!(result.deletes, ["004"]);
	assert_eq!(result.stats.unchanged, 1);
}

#[test]
fn contra_un_baseline_vacio_todo_es_upsert() {
	let result = diff(&[], &["001\tANA", "002\tLUIS"], &[]).unwrap();

	assert_eq!(result.upserts, ["001\tANA", "002\tLUIS"]);
	assert_eq!(result.deletes, Vec::<String>::new());
}

#[test]
fn re_emite_como_upsert_las_claves_forzadas_aunque_no_hayan_cambiado() {
	let result = diff(&["001\tANA", "002\tLUIS"], &["001\tANA", "002\tLUIS"], &["002"]).unwrap();

	assert_eq!(result.upserts, ["002\tLUIS"]);
}

#[test]
fn con_claves_repetidas_se_queda_con_la_primera_aparicion() {
	let result = diff(&[], &["001\tANA", "001\tOTRA", "002\tLUIS"], &[]).unwrap();

	assert_eq!(result.upserts, ["001\tANA", "002\tLUIS"]);
	assert_eq!(result.stats.next_duplicates, 1);
}

#[test]
fn falla_si_un_snapshot_no_esta_ordenado_en_vez_de_producir_un_delta_incorrecto() {
	let result = diff(&[], &["002\tLUIS", "001\tANA"], &[]);

	assert!(matches!(result, Err(DiffError::Unsorted { side: "next", .. })));
}
