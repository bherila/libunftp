//! `REST` offsets must apply to one transfer command only. An offset that outlives a failed
//! transfer truncates the next download or, worse, silently corrupts the next upload.

pub mod common;

use common::{TestServer, read_from_server, send_to_server, tcp_pasv_connect};
use std::net::SocketAddr;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

struct Client {
    control: TcpStream,
    buffer: Vec<u8>,
}

impl Client {
    async fn login(server: &TestServer) -> Self {
        let mut client = Self {
            control: server.connect().await,
            buffer: vec![0; 1024],
        };
        assert_eq!(client.reply().await, "220 Welcome test\r\n");
        assert_eq!(client.send("USER test").await, "331 Password Required\r\n");
        assert_eq!(client.send("PASS test").await, "230 User logged in, proceed\r\n");
        client
    }

    async fn reply(&mut self) -> String {
        read_from_server(&mut self.buffer, &self.control).await.to_string()
    }

    async fn send(&mut self, command: &str) -> String {
        send_to_server(&format!("{command}\r\n"), &self.control).await;
        self.reply().await
    }

    async fn rest(&mut self, offset: u64) {
        assert!(self.send(&format!("REST {offset}")).await.starts_with("350 "));
    }

    async fn passive(&mut self) -> TcpStream {
        let reply = self.send("EPSV").await;
        let port = reply
            .split('|')
            .nth(3)
            .unwrap_or_else(|| panic!("unexpected EPSV reply: {reply}"))
            .parse()
            .unwrap();
        tcp_pasv_connect(SocketAddr::new([127, 0, 0, 1].into(), port)).await.unwrap()
    }

    async fn retrieve(&mut self, path: &str) -> (String, Vec<u8>) {
        let mut data = self.passive().await;
        assert!(self.send(&format!("RETR {path}")).await.starts_with("150 "));
        let mut content = Vec::new();
        data.read_to_end(&mut content).await.unwrap();
        (self.reply().await, content)
    }

    async fn store(&mut self, path: &str, content: &[u8]) -> String {
        let mut data = self.passive().await;
        assert!(self.send(&format!("STOR {path}")).await.starts_with("150 "));
        // A rejected upload may close the data connection before accepting the content.
        let _ = data.write_all(content).await;
        drop(data);
        self.reply().await
    }
}

#[tokio::test(flavor = "current_thread")]
async fn offset_applies_to_the_next_transfer_only() {
    let server = TestServer::start().await;
    std::fs::write(server.root.0.join("file"), "0123456789").unwrap();
    let mut client = Client::login(&server).await;

    client.rest(4).await;
    let (reply, content) = client.retrieve("file").await;
    assert!(reply.starts_with("226 "), "{reply}");
    assert_eq!(content, b"456789");

    let (reply, content) = client.retrieve("file").await;
    assert!(reply.starts_with("226 "), "{reply}");
    assert_eq!(content, b"0123456789");
}

#[tokio::test(flavor = "current_thread")]
async fn failed_download_discards_the_offset() {
    let server = TestServer::start().await;
    std::fs::write(server.root.0.join("file"), "0123456789").unwrap();
    let mut client = Client::login(&server).await;

    client.rest(4).await;
    let (reply, _) = client.retrieve("missing").await;
    assert!(reply.starts_with("550 "), "{reply}");

    let (reply, content) = client.retrieve("file").await;
    assert!(reply.starts_with("226 "), "{reply}");
    assert_eq!(content, b"0123456789");
}

#[tokio::test(flavor = "current_thread")]
async fn failed_upload_discards_the_offset() {
    let server = TestServer::start().await;
    let file = server.root.0.join("file");
    std::fs::write(&file, "0123456789").unwrap();
    let mut client = Client::login(&server).await;

    client.rest(4).await;
    let reply = client.store("missing/file", b"new").await;
    assert!(!reply.starts_with("226 "), "{reply}");

    let reply = client.store("file", b"new").await;
    assert!(reply.starts_with("226 "), "{reply}");
    assert_eq!(std::fs::read(&file).unwrap(), b"new");
}

/// The command was received, so it used up the offset even though it could not start.
#[tokio::test(flavor = "current_thread")]
async fn transfer_without_data_connection_discards_the_offset() {
    let server = TestServer::start().await;
    std::fs::write(server.root.0.join("file"), "0123456789").unwrap();
    let mut client = Client::login(&server).await;

    client.rest(4).await;
    let reply = client.send("RETR file").await;
    assert!(reply.starts_with("425 "), "{reply}");

    let (reply, content) = client.retrieve("file").await;
    assert!(reply.starts_with("226 "), "{reply}");
    assert_eq!(content, b"0123456789");
}

/// An append uses the current length, and a unique upload has no prefix to resume.
/// Reject a nonzero marker before requesting bytes and close the unused data socket.
#[tokio::test]
async fn append_and_unique_upload_reject_restarts() {
    let server = TestServer::start().await;
    let file = server.root.0.join("file");
    std::fs::write(&file, "original").unwrap();
    let mut client = Client::login(&server).await;

    for command in ["STOU", "APPE file"] {
        let mut data = client.passive().await;
        client.rest(4).await;
        let reply = client.send(command).await;
        assert!(reply.starts_with("503 "), "{command}: {reply}");
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), data.read(&mut [0])).await;
        // Closing a listener before accept may reset the socket instead of sending EOF.
        match closed.expect("unused data connection stayed open") {
            Ok(0) => {}
            Err(err) if matches!(err.kind(), std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted) => {}
            other => panic!("expected a closed data socket, got {other:?}"),
        }
        let (reply, content) = client.retrieve("file").await;
        assert!(reply.starts_with("226 "), "{reply}");
        assert_eq!(content, b"original");
    }

    // A listener without a connected client must also be discarded.
    assert!(client.send("EPSV").await.starts_with("229 "));
    client.rest(4).await;
    assert!(client.send("STOU").await.starts_with("503 "));
    assert!(client.send("STOR file").await.starts_with("425 "));
    assert_eq!(std::fs::read_dir(&server.root.0).unwrap().count(), 1);
}

/// REST 0 cancels a pending restart. STOU must store the bytes under the name in its reply.
#[tokio::test]
async fn unique_upload_after_reset_starts_at_zero() {
    let server = TestServer::start().await;
    let mut client = Client::login(&server).await;
    let mut data = client.passive().await;
    client.rest(4).await;
    client.rest(0).await;
    let reply = client.send("STOU").await;
    let name = reply.strip_prefix("150 ").unwrap().trim_end();
    data.write_all(b"unique").await.unwrap();
    drop(data);
    assert!(client.reply().await.starts_with("226 "));
    assert_eq!(std::fs::read(server.root.0.join(name)).unwrap(), b"unique");
}
