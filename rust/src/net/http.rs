use std::path::Path;
use std::time::Duration;

use anyhow::{Context, bail};
use futures_util::StreamExt;
use reqwest::header::HeaderMap;
use tokio::io::{AsyncWriteExt, BufWriter};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const HEAD_TIMEOUT: Duration = Duration::from_secs(120);
const HEAD_ATTEMPTS: u32 = 3;
const DOWNLOAD_ATTEMPTS: u32 = 5;
const WRITE_BUFFER_BYTES: usize = 8 * 1024 * 1024;

/// # Errors
/// Falla si no se puede crear el cliente HTTP.
pub fn http_client() -> anyhow::Result<reqwest::Client> {
	reqwest::Client::builder().connect_timeout(CONNECT_TIMEOUT).build().context("no se pudo crear el cliente HTTP")
}

async fn backoff(attempt: u32) {
	tokio::time::sleep(Duration::from_secs(1 << attempt.min(5))).await;
}

// Cabeceras de la respuesta final (tras redirecciones) a un HEAD.
/// # Errors
/// Falla si el HEAD no responde 2xx tras los reintentos.
pub async fn head(client: &reqwest::Client, url: &str, label: &str) -> anyhow::Result<HeaderMap> {
	let mut last_error = None;
	for attempt in 1..=HEAD_ATTEMPTS {
		match client.head(url).timeout(HEAD_TIMEOUT).send().await.and_then(reqwest::Response::error_for_status) {
			Ok(response) => return Ok(response.headers().clone()),
			Err(error) => last_error = Some(error.without_url()),
		}
		if attempt < HEAD_ATTEMPTS {
			backoff(attempt).await;
		}
	}
	Err(last_error.context("HEAD sin intentos")?).with_context(|| format!("HEAD de {label} falló"))
}

// De socket a disco en streaming: memoria constante aunque el archivo pese cientos de MB.
// La URL (puede llevar firma) nunca se loguea.
/// # Errors
/// Falla si la descarga no se completa tras los reintentos.
pub async fn download(client: &reqwest::Client, url: &str, file: &Path, label: &str) -> anyhow::Result<u64> {
	let mut last_error = None;
	for attempt in 1..=DOWNLOAD_ATTEMPTS {
		match download_once(client, url, file).await {
			Ok(bytes) => return Ok(bytes),
			Err(error) => {
				eprintln!("[http] descarga de {label} falló (intento {attempt}/{DOWNLOAD_ATTEMPTS}): {error:#}");
				last_error = Some(error);
			}
		}
		if attempt < DOWNLOAD_ATTEMPTS {
			backoff(attempt).await;
		}
	}
	Err(last_error.context("descarga sin intentos")?).with_context(|| format!("descarga de {label} falló"))
}

async fn download_once(client: &reqwest::Client, url: &str, file: &Path) -> anyhow::Result<u64> {
	let response = client.get(url).send().await.map_err(reqwest::Error::without_url)?;
	let status = response.status();
	if !status.is_success() {
		bail!("HTTP {status}");
	}
	let mut writer = BufWriter::with_capacity(WRITE_BUFFER_BYTES, tokio::fs::File::create(file).await?);
	let mut body = response.bytes_stream();
	let mut written = 0u64;
	while let Some(chunk) = body.next().await {
		let chunk = chunk.map_err(reqwest::Error::without_url)?;
		writer.write_all(&chunk).await?;
		written += chunk.len() as u64;
	}
	writer.flush().await?;
	Ok(written)
}
