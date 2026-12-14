use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::Context;
use aws_config::{BehaviorVersion, Region};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::{RequestChecksumCalculation, ResponseChecksumValidation};
use aws_sdk_s3::primitives::ByteStream;
use chrono::{SecondsFormat, Utc};
use serde_json::{Value, json};
use tokio::io::{AsyncWriteExt, BufWriter};

use crate::config::SnapshotConfig;
use crate::stream::file_line_reader::FileLineReader;
use crate::sync::application::snapshot_source::PreparedSnapshot;
use crate::sync::application::snapshot_store::SnapshotStore;
use crate::sync::domain::entity::Entity;
use crate::sync::domain::line_reader::BoxLineReader;
use crate::sync::domain::source_version::SourceVersion;

const WRITE_BUFFER_BYTES: usize = 8 * 1024 * 1024;

// Layout: <prefix>/<id>/{dni,ruc}.tsv + manifest.json. El manifest se escribe al final:
// su existencia es lo que marca un snapshot como completo. Compatible con el migrador
// en TypeScript (mismas claves y mismo `sourceTag`).
pub struct S3SnapshotStore {
	client: Client,
	bucket: String,
	prefix: String,
	// Copia local de los snapshots leídos: el diff lee de disco, no de un stream HTTP.
	cache_dir: PathBuf,
}

impl S3SnapshotStore {
	// Credenciales por la cadena estándar: task role en ECS, AWS_* fuera.
	pub async fn connect(config: &SnapshotConfig, cache_dir: PathBuf) -> Self {
		let mut loader = aws_config::defaults(BehaviorVersion::latest()).region(Region::new(config.region.clone()));
		if let Some(endpoint) = &config.endpoint {
			loader = loader.endpoint_url(endpoint);
		}
		let shared = loader.load().await;
		// Sin CRC32 por objeto, igual que el migrador en TypeScript (curl + URL prefirmada): el
		// checksum obliga a releer 2,3 GB por subida y por bajada; la integridad la da TLS.
		let s3_config = aws_sdk_s3::config::Builder::from(&shared)
			.force_path_style(config.endpoint.is_some())
			.request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
			.response_checksum_validation(ResponseChecksumValidation::WhenRequired)
			.build();
		Self { client: Client::from_conf(s3_config), bucket: config.bucket.clone(), prefix: config.prefix.clone(), cache_dir }
	}

	fn data_key(&self, id: &str, entity: Entity) -> String {
		format!("{}/{id}/{}.tsv", self.prefix, entity.name())
	}

	fn manifest_key(&self, id: &str) -> String {
		format!("{}/{id}/manifest.json", self.prefix)
	}

	async fn download(&self, id: &str, entity: Entity) -> anyhow::Result<PathBuf> {
		let local = self.cache_dir.join(id).join(format!("{}.tsv", entity.name()));
		if tokio::fs::try_exists(&local).await? {
			return Ok(local);
		}
		tokio::fs::create_dir_all(self.cache_dir.join(id)).await?;
		let key = self.data_key(id, entity);
		let partial = local.with_extension("tsv.partial");
		let start = Instant::now();
		let object = self.client.get_object().bucket(&self.bucket).key(&key).send().await.with_context(|| format!("GET {key}"))?;
		let mut body = object.body.into_async_read();
		let mut file = BufWriter::with_capacity(WRITE_BUFFER_BYTES, tokio::fs::File::create(&partial).await?);
		tokio::io::copy(&mut body, &mut file).await.with_context(|| format!("descarga de {key}"))?;
		file.flush().await?;
		tokio::fs::rename(&partial, &local).await?;
		println!("[s3] {id}/{}.tsv descargado en {}ms", entity.name(), start.elapsed().as_millis());
		Ok(local)
	}

	async fn manifest(&self, id: &str) -> anyhow::Result<Option<Value>> {
		let key = self.manifest_key(id);
		let object = match self.client.get_object().bucket(&self.bucket).key(&key).send().await {
			Ok(object) => object,
			Err(error) if error.as_service_error().is_some_and(aws_sdk_s3::operation::get_object::GetObjectError::is_no_such_key) => {
				return Ok(None);
			}
			Err(error) => return Err(error).with_context(|| format!("GET {key}")),
		};
		let bytes = object.body.collect().await?.into_bytes();
		Ok(Some(serde_json::from_slice(&bytes).with_context(|| format!("{key} no es JSON"))?))
	}

	async fn upload(&self, snapshot: &PreparedSnapshot, entity: Entity) -> anyhow::Result<()> {
		let key = self.data_key(&snapshot.id, entity);
		let start = Instant::now();
		let body = ByteStream::from_path(snapshot.files.get(entity)).await?;
		// UNSIGNED-PAYLOAD: firmar el cuerpo exige leer el archivo entero una vez más para
		// hashearlo antes de enviarlo.
		self.client
			.put_object()
			.bucket(&self.bucket)
			.key(&key)
			.body(body)
			.customize()
			.disable_payload_signing()
			.send()
			.await
			.with_context(|| format!("PUT {key}"))?;
		println!("[s3] {}/{}.tsv subido en {}ms", snapshot.id, entity.name(), start.elapsed().as_millis());
		Ok(())
	}
}

impl SnapshotStore for S3SnapshotStore {
	async fn exists(&self, id: &str) -> anyhow::Result<bool> {
		let key = self.manifest_key(id);
		match self.client.head_object().bucket(&self.bucket).key(&key).send().await {
			Ok(_) => Ok(true),
			Err(error) if error.as_service_error().is_some_and(aws_sdk_s3::operation::head_object::HeadObjectError::is_not_found) => {
				Ok(false)
			}
			Err(error) => Err(error).with_context(|| format!("HEAD {key}")),
		}
	}

	async fn read(&self, id: &str, entity: Entity) -> anyhow::Result<BoxLineReader> {
		let local = self.download(id, entity).await?;
		Ok(Box::new(FileLineReader::open(&local)?))
	}

	// Un PUT simple admite hasta 5 GB (ruc.tsv pesa ~1,7 GB); el SDK lo lee del disco en streaming.
	async fn save(&self, snapshot: &PreparedSnapshot, source_version: &SourceVersion) -> anyhow::Result<()> {
		tokio::try_join!(self.upload(snapshot, Entity::Dni), self.upload(snapshot, Entity::Ruc))?;
		let manifest = json!({
			"id": snapshot.id,
			"rows": { "dni": snapshot.rows.dni, "ruc": snapshot.rows.ruc },
			"sourceTag": match source_version {
				SourceVersion::Known(tag) => Value::from(tag.as_str()),
				SourceVersion::Unknown => Value::Null,
			},
			"savedAt": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
		});
		let key = self.manifest_key(&snapshot.id);
		self.client
			.put_object()
			.bucket(&self.bucket)
			.key(&key)
			.content_type("application/json")
			.body(ByteStream::from(manifest.to_string().into_bytes()))
			.send()
			.await
			.with_context(|| format!("PUT {key}"))?;
		Ok(())
	}

	// Los manifests anteriores a la huella no traen `sourceTag`: cuentan como desconocidos.
	async fn source_version(&self, id: &str) -> anyhow::Result<SourceVersion> {
		let tag = self.manifest(id).await?.and_then(|manifest| manifest.get("sourceTag")?.as_str().map(str::to_owned));
		Ok(tag.map_or(SourceVersion::Unknown, SourceVersion::Known))
	}

	async fn prune_except(&self, keep: &HashSet<String>) -> anyhow::Result<()> {
		let root = format!("{}/", self.prefix);
		let mut stale = Vec::new();
		let mut pages = self.client.list_objects_v2().bucket(&self.bucket).prefix(&root).into_paginator().send();
		while let Some(page) = pages.next().await {
			for object in page?.contents() {
				let Some(key) = object.key() else { continue };
				let id = key[root.len()..].split('/').next().unwrap_or_default();
				if !id.is_empty() && !keep.contains(id) {
					stale.push(key.to_owned());
				}
			}
		}
		// El manifest primero: si se corta a mitad, el snapshot ya no cuenta como completo.
		stale.sort_by_key(|key| !key.ends_with("manifest.json"));
		for key in stale {
			self.client.delete_object().bucket(&self.bucket).key(&key).send().await.with_context(|| format!("DELETE {key}"))?;
		}
		Ok(())
	}
}
