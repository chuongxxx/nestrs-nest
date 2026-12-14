// All three coordinator connections (discovery, membership and offset
// commits) must authenticate, including when the coordinator changes.
use super::*;
use rsasl::prelude::{Mechname, SASLClient, SASLConfig};
#[derive(Clone)]
pub(crate) struct Security {
    #[cfg(feature = "kafka-tls")]
    tls: Option<openssl::ssl::SslConnector>,
    sasl: Option<Sasl>,
}
#[derive(Clone)]
enum Sasl {
    Password(String, Arc<SASLConfig>),
    OAuth(crate::KafkaClientContext),
}

fn denied() -> Error {
    Error::new(
        ErrorKind::PermissionDenied,
        "Kafka group authentication failed",
    )
}
impl Security {
    pub(crate) fn new(
        p: &BTreeMap<String, String>,
        context: crate::KafkaClientContext,
    ) -> Result<Self> {
        let protocol = p
            .get("security.protocol")
            .map(|s| s.to_ascii_uppercase())
            .unwrap_or_else(|| "PLAINTEXT".into());
        let (tls, sasl) = match protocol.as_str() {
            "PLAINTEXT" => (false, false),
            "SSL" => (true, false),
            "SASL_PLAINTEXT" => (false, true),
            "SASL_SSL" => (true, true),
            _ => return Err(Error::other("unsupported Kafka security.protocol")),
        };
        #[cfg(not(feature = "kafka-tls"))]
        if tls {
            return Err(Error::other("Kafka SSL requires the kafka-tls feature"));
        }
        let sasl = if sasl {
            let mechanism = p
                .get("sasl.mechanism")
                .or_else(|| p.get("sasl.mechanisms"))
                .ok_or_else(|| Error::other("Kafka SASL mechanism required"))?
                .to_ascii_uppercase();
            if mechanism == "OAUTHBEARER" {
                context.access_token()?;
                Some(Sasl::OAuth(context))
            } else {
                if !matches!(
                    mechanism.as_str(),
                    "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512"
                ) {
                    return Err(Error::other(
                        "Unsupported SASL mechanism for NestReplyPartitionAssigner",
                    ));
                }
                let config = SASLConfig::with_credentials(
                    None,
                    p.get("sasl.username").ok_or_else(denied)?.clone(),
                    p.get("sasl.password").ok_or_else(denied)?.clone(),
                )
                .map_err(|_| denied())?;
                Some(Sasl::Password(mechanism, config))
            }
        } else {
            None
        };
        Ok(Self {
            #[cfg(feature = "kafka-tls")]
            tls: if tls {
                Some(Self::tls_connector(p)?)
            } else {
                None
            },
            sasl,
        })
    }
    #[cfg(feature = "kafka-tls")]
    fn tls_connector(p: &BTreeMap<String, String>) -> Result<openssl::ssl::SslConnector> {
        use openssl::{
            pkey::PKey,
            ssl::{SslConnector, SslMethod},
            x509::X509,
        };
        let mut builder = SslConnector::builder(SslMethod::tls_client())?;
        if let Some(path) = p.get("ssl.ca.location") {
            builder.set_ca_file(path)?
        }
        if let Some(pem) = p.get("ssl.ca.pem") {
            for cert in X509::stack_from_pem(pem.as_bytes())? {
                builder.cert_store_mut().add_cert(cert)?
            }
        }
        let read = |key: &str| -> Result<Option<Vec<u8>>> {
            if let Some(pem) = p.get(&format!("{key}.pem")) {
                Ok(Some(pem.as_bytes().to_vec()))
            } else {
                p.get(&format!("{key}.location"))
                    .map(std::fs::read)
                    .transpose()
            }
        };
        match (read("ssl.certificate")?, read("ssl.key")?) {
            (Some(cert), Some(key)) => {
                let mut chain = X509::stack_from_pem(&cert)?.into_iter();
                let leaf = chain.next().ok_or_else(invalid)?;
                builder.set_certificate(&leaf)?;
                for ca in chain {
                    builder.add_extra_chain_cert(ca)?
                }
                let private = if let Some(password) = p.get("ssl.key.password") {
                    PKey::private_key_from_pem_passphrase(&key, password.as_bytes())?
                } else {
                    PKey::private_key_from_pem_passphrase(&key, b"")?
                };
                builder.set_private_key(&private)?;
                builder.check_private_key()?;
            }
            (None, None) => {}
            _ => {
                return Err(Error::other(
                    "Kafka client certificate and private key must be set together",
                ));
            }
        }
        Ok(builder.build())
    }
    pub(super) async fn connect(&self, addr: &str) -> Result<Broker> {
        let (host, port) = addr.rsplit_once(':').ok_or_else(invalid)?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let tcp = TcpStream::connect((host, port.parse::<u16>().map_err(|_| invalid())?)).await?;
        #[cfg(feature = "kafka-tls")]
        let stream: Box<dyn Connection> = if let Some(connector) = &self.tls {
            let ssl = connector.configure()?.into_ssl(host)?;
            let mut stream = tokio_openssl::SslStream::new(ssl, tcp)?;
            std::pin::Pin::new(&mut stream)
                .connect()
                .await
                .map_err(Error::other)?;
            Box::new(stream)
        } else {
            Box::new(tcp)
        };
        #[cfg(not(feature = "kafka-tls"))]
        let stream: Box<dyn Connection> = Box::new(tcp);

        let mut broker = Broker(stream, 0, addr.to_owned(), None);
        self.authenticate(&mut broker).await?;
        Ok(broker)
    }

    pub(super) async fn refresh_if_due(&self, broker: &mut Broker) -> Result<()> {
        if broker
            .3
            .is_some_and(|expires| tokio::time::Instant::now() >= expires)
        {
            self.authenticate(broker).await?;
        }
        Ok(())
    }

    async fn authenticate(&self, broker: &mut Broker) -> Result<()> {
        let Some(sasl) = &self.sasl else {
            return Ok(());
        };
        let mechanism = match sasl {
            Sasl::Password(mechanism, _) => mechanism.as_str(),
            Sasl::OAuth(_) => "OAUTHBEARER",
        };
        let mut f = Frame::default();
        f.string(mechanism)?;
        let reply = broker.request(17, 1, f).await?;
        let mut read = Read(&reply);
        read.check()?;
        let mut offered = false;
        for _ in 0..read.count()? {
            offered |= read.string()? == mechanism;
        }
        if !offered {
            return Err(denied());
        }

        match sasl {
            Sasl::OAuth(context) => {
                let token = context.access_token()?;
                let message = format!("n,,\x01auth=Bearer {}\x01\x01", token.value);
                let (_, lifetime) = exchange(broker, message.as_bytes()).await?;
                // The broker may require reauthentication sooner than the JWT expiry.
                if lifetime > 0 {
                    broker.3 = tokio::time::Instant::now().checked_add(Duration::from_millis(
                        (lifetime as u64).saturating_mul(2) / 3,
                    ));
                } else {
                    broker.3 = None;
                }
                Ok(())
            }
            Sasl::Password(_, config) => {
                let mech = Mechname::parse(mechanism.as_bytes()).map_err(|_| denied())?;
                let mut session = SASLClient::new(config.clone())
                    .start_suggested(&[mech])
                    .map_err(|_| denied())?;
                let mut input: Option<Vec<u8>> = None;
                for _ in 0..4 {
                    let mut output = Vec::new();
                    let state = session
                        .step(input.as_deref(), &mut output)
                        .map_err(|_| denied())?;
                    if state.has_sent_message() {
                        input = Some(exchange(broker, &output).await?.0);
                    }
                    if state.is_finished() {
                        return Ok(());
                    }
                }
                Err(denied())
            }
        }
    }
}

async fn exchange(broker: &mut Broker, message: &[u8]) -> Result<(Vec<u8>, i64)> {
    let mut f = Frame::default();
    f.bytes(message);
    let reply = broker.request(36, 1, f).await?;
    let mut reader = Read(&reply);
    reader.check().map_err(|_| denied())?;
    let n = reader.short()?;
    if n > 0 {
        reader.take(n as usize)?;
    }
    let answer = reader.bytes()?.to_vec();
    let lifetime = i64::from_be_bytes(reader.take(8)?.try_into().unwrap());
    Ok((answer, lifetime))
}
