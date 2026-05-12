use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct ShredPacket {
    pub data: Vec<u8>,
    pub received_at: Instant,
    pub src_ip: IpAddr,
}

pub struct UdpReceiver {
    pub source_name: String,
    pub udp_port: u16,
    pub rcvbuf_bytes: usize,
}

impl UdpReceiver {
    pub fn run(self, tx: mpsc::UnboundedSender<ShredPacket>, cancel: CancellationToken) {
        let addr: SocketAddr = format!("0.0.0.0:{}", self.udp_port).parse().unwrap();
        let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))
            .unwrap_or_else(|e| panic!("create socket: {e}"));
        let _ = socket.set_reuse_address(true);
        if let Err(e) = socket.set_recv_buffer_size(self.rcvbuf_bytes) {
            tracing::warn!(
                port = self.udp_port,
                requested = self.rcvbuf_bytes,
                error = %e,
                "set_recv_buffer_size failed; using kernel default"
            );
        }
        socket
            .bind(&SockAddr::from(addr))
            .unwrap_or_else(|e| panic!("bind UDP port {}: {e}", self.udp_port));
        let socket: UdpSocket = socket.into();
        socket
            .set_read_timeout(Some(Duration::from_millis(100)))
            .expect("set_read_timeout");

        let actual = {
            let s2 = Socket::from(socket.try_clone().expect("clone"));
            s2.recv_buffer_size().unwrap_or(0)
        };
        tracing::info!(
            source = %self.source_name,
            port = self.udp_port,
            requested_rcvbuf = self.rcvbuf_bytes,
            actual_rcvbuf = actual,
            "udp receiver bound"
        );

        let mut buf = [0u8; 2048];
        loop {
            if cancel.is_cancelled() {
                break;
            }
            match socket.recv_from(&mut buf) {
                Ok((n, addr)) => {
                    let received_at = Instant::now();
                    let pkt = ShredPacket {
                        data: buf[..n].to_vec(),
                        received_at,
                        src_ip: addr.ip(),
                    };
                    if tx.send(pkt).is_err() {
                        break;
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(ref e) if e.kind() == std::io::ErrorKind::TimedOut => continue,
                Err(_) => continue,
            }
        }
    }
}
