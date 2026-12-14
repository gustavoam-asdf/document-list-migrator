// Huella de una publicación del padrón (el ETag del zip de SUNAT). Sin huella no se
// puede afirmar que el padrón no cambió, y la corrida se hace completa.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceVersion {
	Known(String),
	Unknown,
}

#[must_use]
pub fn is_same_publication(a: &SourceVersion, b: &SourceVersion) -> bool {
	matches!((a, b), (SourceVersion::Known(x), SourceVersion::Known(y)) if x == y)
}
