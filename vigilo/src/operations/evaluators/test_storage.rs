//! Bounded, in-process object endpoint for PostgreSQL catalog and installer fixtures.
//! Signed S3 compatibility and recovery are exercised by the live service tier.

use std::collections::BTreeMap;

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use tokio::io::{
    AsyncBufReadExt,
    AsyncReadExt,
    AsyncWriteExt,
    BufReader,
};

use crate::operations::evaluators::RegistryBinding;

pub(crate) struct Storage {
    pub(crate) binding: RegistryBinding,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Storage {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Storage {
    pub(crate) async fn start() -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let owner = toml::from_str::<crate::blob_storage::config::OwnerConfig>(&format!(
            "provider='s3'\nalias='test-registry'\nbucket='reg-fixture'\nprefix='objects'\nregion='us-east-1'\nendpoint='http://{}'\nallow_http=true\npath_style=true\n",
            listener.local_addr()?
        ))?.with_credentials(aws_sdk_s3::config::SharedCredentialsProvider::new(
            aws_sdk_s3::config::Credentials::new("fixture", "fixture", None, None, "fixture"),
        ))?;
        let server = tokio::spawn(async move {
            let mut objects = BTreeMap::new();
            while let Ok((socket, _)) = listener.accept().await {
                serve(socket, &mut objects)
                    .await
                    .expect("registry fixture request");
            }
        });
        Ok(Self {
            binding: RegistryBinding::from_owner(owner)?,
            server,
        })
    }
}

async fn serve(
    socket: tokio::net::TcpStream,
    objects: &mut BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    let mut socket = BufReader::new(socket);
    let mut request = String::new();
    if socket.read_line(&mut request).await? == 0 {
        return Ok(());
    }
    let mut request = request.split_whitespace();
    let method = request.next().context("missing request method")?;
    let uri = request.next().context("missing request path")?;
    let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
    let mut len = 0;
    let mut expect = false;
    for _ in 0..64 {
        let mut line = String::new();
        socket.read_line(&mut line).await?;
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.trim_end().split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                len = value.trim().parse::<usize>()?;
            }
            if name.eq_ignore_ascii_case("expect") {
                expect = true;
            }
        }
    }
    ensure!(len <= 8 * 1024 * 1024, "fixture request too large");
    if expect {
        socket
            .get_mut()
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await?;
    }
    let mut body = vec![0; len];
    socket.read_exact(&mut body).await?;
    let (status, response) = match method {
        "PUT" if objects.contains_key(path) => ("412 Precondition Failed", b"".as_slice()),
        "PUT" => {
            objects.insert(path.to_owned(), body);
            ("200 OK", b"".as_slice())
        }
        "GET" => match objects.get(path) {
            Some(bytes) => ("200 OK", bytes.as_slice()),
            None => (
                "404 Not Found",
                b"<Error><Code>NoSuchKey</Code></Error>".as_slice(),
            ),
        },
        "POST"
            if query
                .split('&')
                .any(|field| matches!(field, "delete" | "delete=")) =>
        {
            for key in std::str::from_utf8(&body)?.split("<Key>").skip(1) {
                let key = key
                    .split_once("</Key>")
                    .context("missing delete key terminator")?
                    .0;
                objects.remove(&format!("/reg-fixture/{key}"));
            }
            ("200 OK", b"<DeleteResult/>".as_slice())
        }
        _ => anyhow::bail!("unexpected registry fixture method {method}"),
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: application/xml\r\nETag: \"fixture\"\r\nConnection: close\r\n\r\n",
        response.len()
    );
    socket.get_mut().write_all(head.as_bytes()).await?;
    socket.get_mut().write_all(response).await?;
    socket.get_mut().shutdown().await?;
    Ok(())
}
