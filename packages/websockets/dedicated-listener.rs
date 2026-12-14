use http_body_util::{BodyExt, Empty};
use hyper::{Response, StatusCode, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use nest_core::adapters::http_services::HttpService;
use std::{convert::Infallible, sync::Arc};
#[derive(Clone)]
pub struct ListenerOptions {
    pub host: String,
    pub tls: Option<Arc<tokio_rustls::rustls::ServerConfig>>,
}
impl Default for ListenerOptions {
    fn default() -> Self {
        Self {
            host: String::new(),
            tls: None,
        }
    }
}

use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};
pub struct DedicatedListener(Option<JoinHandle<()>>);
impl Drop for DedicatedListener {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}
impl DedicatedListener {
    pub async fn close(mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
            let _ = task.await;
        }
    }
    pub async fn bind(
        port: u16,
        path: &str,
        service: HttpService,
        capacity: usize,
    ) -> Result<Self, String> {
        Self::bindWithOptions(port, path, service, capacity, ListenerOptions::default()).await
    }
    pub async fn bindWithOptions(
        port: u16,
        path: &str,
        service: HttpService,
        capacity: usize,
        options: ListenerOptions,
    ) -> Result<Self, String> {
        if capacity == 0 {
            return Err("Gateway capacity must be positive".into());
        }
        let tls = options.tls.map(tokio_rustls::TlsAcceptor::from);

        let listener = if options.host.is_empty() {
            // Like listen(port) in Node, prefer an unspecified dual-stack listener.
            // Only fall back when IPv6 is unavailable, never after a port conflict.
            match dual_stack(port) {
                Ok(listener) => listener,
                Err(err) if err.kind() == std::io::ErrorKind::AddrInUse => {
                    return Err(format!("Gateway port {port}: {err}"));
                }
                Err(_) => TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, port))
                    .await
                    .map_err(|err| err.to_string())?,
            }
        } else {
            TcpListener::bind((options.host.as_str(), port))
                .await
                .map_err(|err| format!("Gateway port {port}: {err}"))?
        };
        let path = std::sync::Arc::new(path.trim_end_matches('/').to_owned());
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::new();
            loop {
                tokio::select! {
                               _=clients.join_next(),if !clients.is_empty()=>{},
                               accepted=listener.accept(),if clients.len()<capacity=>{
                               let Ok((stream,_))=accepted else{tokio::time::sleep(std::time::Duration::from_millis(50)).await;continue};
                               let service=service.clone();let path=path.clone();let tls=tls.clone();
                               clients.spawn(async move{
                               let http=service_fn(move|req:hyper::Request<hyper::body::Incoming>|{
                               let service=service.clone();let path=path.clone();
                               async move{
                               let matches=req.uri().path().strip_prefix(path.as_str()).is_some_and(|s|s.is_empty()||s.starts_with('/'));
                               if matches{return Ok::<_,Infallible>(service(req).await)}
                               let mut response=Response::new(Empty::<bytes::Bytes>::new().map_err(|never|match never{}).boxed_unsync());
                               *response.status_mut()=StatusCode::NOT_FOUND;Ok(response)
                               }});
                               let mut builder=http1::Builder::new();builder.timer(hyper_util::rt::TokioTimer::new()).header_read_timeout(std::time::Duration::from_secs(15));
                               if let Some(tls)=tls{
                if let Ok(Ok(encrypted))=tokio::time::timeout(std::time::Duration::from_secs(10),tls.accept(stream)).await{
                let _=builder.serve_connection(TokioIo::new(encrypted),http).with_upgrades().await;
                }
                }else{let _=builder.serve_connection(TokioIo::new(stream),http).with_upgrades().await;}
                               });
                               }
                               }
            }
        });
        Ok(Self(Some(task)))
    }
}

fn dual_stack(port: u16) -> std::io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_only_v6(false)?;
    socket.set_nonblocking(true)?;
    socket.bind(&std::net::SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, port)).into())?;
    socket.listen(511)?;
    TcpListener::from_std(socket.into())
}
