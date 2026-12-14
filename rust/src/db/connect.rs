use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, aws_lc_rs, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use tokio_postgres::config::SslMode;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::config::DatabaseConfig;

const POOL_SIZE: usize = 5;

// RDS presenta un cert firmado por la Amazon RDS CA, que no está en el trust store: se
// cifra sin verificar la cadena (equivale a `sslmode=require`, igual que el api con
// Prisma). La conexión va dentro del VPC por membresía de SG.
#[derive(Debug)]
struct EncryptWithoutVerifying(Arc<CryptoProvider>);

impl ServerCertVerifier for EncryptWithoutVerifying {
	fn verify_server_cert(
		&self,
		_end_entity: &CertificateDer<'_>,
		_intermediates: &[CertificateDer<'_>],
		_server_name: &ServerName<'_>,
		_ocsp_response: &[u8],
		_now: UnixTime,
	) -> Result<ServerCertVerified, rustls::Error> {
		Ok(ServerCertVerified::assertion())
	}

	fn verify_tls12_signature(
		&self,
		message: &[u8],
		cert: &CertificateDer<'_>,
		dss: &DigitallySignedStruct,
	) -> Result<HandshakeSignatureValid, rustls::Error> {
		verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
	}

	fn verify_tls13_signature(
		&self,
		message: &[u8],
		cert: &CertificateDer<'_>,
		dss: &DigitallySignedStruct,
	) -> Result<HandshakeSignatureValid, rustls::Error> {
		verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
	}

	fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
		self.0.signature_verification_algorithms.supported_schemes()
	}
}

fn tls_connector() -> anyhow::Result<MakeRustlsConnect> {
	let provider = Arc::new(aws_lc_rs::default_provider());
	let config = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
		.with_safe_default_protocol_versions()
		.context("TLS: versiones de protocolo")?
		.dangerous()
		.with_custom_certificate_verifier(Arc::new(EncryptWithoutVerifying(provider)))
		.with_no_client_auth();
	Ok(MakeRustlsConnect::new(config))
}

fn pg_config(database: &DatabaseConfig) -> tokio_postgres::Config {
	let mut config = tokio_postgres::Config::new();
	config
		.host(&database.host)
		.port(database.port)
		.user(&database.user)
		.password(&database.password)
		.dbname(&database.name)
		.ssl_mode(if database.use_ssl { SslMode::Require } else { SslMode::Disable })
		.connect_timeout(Duration::from_secs(30))
		.application_name("document-list-migrator");
	config
}

/// # Errors
/// Falla si no se puede armar el TLS o el pool.
pub fn create_pool(database: &DatabaseConfig) -> anyhow::Result<Pool> {
	let manager = Manager::from_config(pg_config(database), tls_connector()?, ManagerConfig { recycling_method: RecyclingMethod::Fast });
	Pool::builder(manager).max_size(POOL_SIZE).build().context("no se pudo crear el pool de Postgres")
}

// Conexión fuera del pool: el advisory lock de sesión vive mientras viva ella.
/// # Errors
/// Falla si no se puede conectar a Postgres.
pub async fn connect_dedicated(database: &DatabaseConfig) -> anyhow::Result<tokio_postgres::Client> {
	let (client, connection) = pg_config(database).connect(tls_connector()?).await.context("no se pudo conectar a Postgres")?;
	tokio::spawn(async move {
		if let Err(error) = connection.await {
			eprintln!("[db] la conexión dedicada terminó con error: {error}");
		}
	});
	Ok(client)
}
