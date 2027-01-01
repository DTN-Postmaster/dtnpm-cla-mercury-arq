use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use dtnpm_cla_mercury_arq::cscl::{
    CSCL_VERSION, CsclFrame, CsclStreamDecoder, FRAME_TYPE_HELLO, encode_frame, encode_raw_envelope,
};
use dtnpm_cla_mercury_arq::{Config, CsclConfig, MercuryCla, PeerEntry};
use hardy_bpa::cla::{
    Acceptance, Cla, ClaAddress, ForwardBundleResult, Segment, Sink, TransferOutcome,
};
use hardy_bpv7::bundle::Id;
use hardy_bpv7::creation_timestamp::CreationTimestamp;
use hardy_bpv7::eid::NodeId;

struct MockSink {
    received_bundles: Arc<Mutex<Vec<Bytes>>>,
    active_peers: Arc<Mutex<Vec<ClaAddress>>>,
    transfer_outcomes: Arc<Mutex<Vec<(Id, TransferOutcome)>>>,
    refuse_dispatch: Arc<AtomicBool>,
}

impl MockSink {
    fn new() -> Self {
        Self {
            received_bundles: Arc::new(Mutex::new(Vec::new())),
            active_peers: Arc::new(Mutex::new(Vec::new())),
            transfer_outcomes: Arc::new(Mutex::new(Vec::new())),
            refuse_dispatch: Arc::new(AtomicBool::new(false)),
        }
    }
}

#[hardy_bpa::async_trait]
impl Sink for MockSink {
    async fn unregister(&self) {}

    async fn add_peer(
        &self,
        address: ClaAddress,
        _node_ids: &[NodeId],
    ) -> hardy_bpa::cla::Result<bool> {
        let mut peers = self.active_peers.lock().await;
        if !peers.contains(&address) {
            peers.push(address);
        }
        Ok(true)
    }

    async fn remove_peer(&self, address: &ClaAddress) -> hardy_bpa::cla::Result<bool> {
        self.active_peers.lock().await.retain(|a| a != address);
        Ok(true)
    }

    async fn dispatch(
        &self,
        _source_node: Option<&NodeId>,
        _cla_address: Option<&ClaAddress>,
        bundle: &mut dyn hardy_bpa::stream::Receiver<Segment>,
    ) -> hardy_bpa::cla::Result<Acceptance> {
        let mut data = Vec::new();
        while let Ok(segment) = bundle.recv().await {
            match segment {
                Segment::Next(b) => data.extend_from_slice(&b),
                Segment::Final(b) => {
                    data.extend_from_slice(&b);
                    break;
                }
            }
        }
        if self.refuse_dispatch.load(Ordering::SeqCst) {
            return Ok(Acceptance::Refused);
        }
        self.received_bundles.lock().await.push(Bytes::from(data));
        Ok(Acceptance::Accepted)
    }

    async fn transfer_outcome(
        &self,
        bundle: &Id,
        outcome: TransferOutcome,
    ) -> hardy_bpa::cla::Result<()> {
        self.transfer_outcomes
            .lock()
            .await
            .push((bundle.clone(), outcome));
        Ok(())
    }
}

async fn read_next_cscl_frame<R: AsyncReadExt + Unpin>(
    reader: &mut R,
    decoder: &mut CsclStreamDecoder,
) -> CsclFrame {
    let mut buf = [0u8; 512];
    loop {
        let n = reader.read(&mut buf).await.unwrap();
        assert!(n > 0, "unexpected EOF while waiting for CSCL frame");
        let frames = decoder.push_bytes(&buf[..n]);
        if let Some(frame) = frames.into_iter().next() {
            return frame;
        }
    }
}

#[tokio::test]
async fn test_mock_mercury_cscl_session_lifecycle_and_dedup() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (mut data_sock, _) = data_listener.accept().await.unwrap();

        let (ctl_r, mut ctl_w) = ctl_sock.into_split();
        let mut reader = tokio::io::BufReader::new(ctl_r);

        async fn read_ctl_line<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> String {
            let mut buf = Vec::new();
            let mut byte = [0u8; 1];
            while reader.read_exact(&mut byte).await.is_ok() {
                if byte[0] == b'\r' || byte[0] == b'\n' {
                    let s = String::from_utf8_lossy(&buf).trim().to_string();
                    if !s.is_empty() {
                        return s;
                    }
                    buf.clear();
                } else {
                    buf.push(byte[0]);
                }
            }
            String::from_utf8_lossy(&buf).trim().to_string()
        }

        let mut mycall = false;
        let mut listen = false;
        let mut monitor = false;
        while !mycall || !listen || !monitor {
            let line = read_ctl_line(&mut reader).await;
            if line.contains("MYCALL STATA") {
                mycall = true;
                ctl_w.write_all(b"OK\r").await.unwrap();
            } else if line.contains("LISTEN ON") {
                listen = true;
                ctl_w.write_all(b"OK\r").await.unwrap();
            } else if line.contains("MONITOR ON") {
                monitor = true;
                ctl_w.write_all(b"OK\r").await.unwrap();
            } else if line.starts_with("BW") {
                ctl_w.write_all(b"OK\r").await.unwrap();
            }
        }

        let conn_cmd = read_ctl_line(&mut reader).await;
        assert!(conn_cmd.contains("CONNECT STATA STATB"), "got {conn_cmd}");
        ctl_w.write_all(b"OK\r").await.unwrap();
        ctl_w
            .write_all(b"CONNECTED STATA STATB 2300\r")
            .await
            .unwrap();

        let mut decoder = CsclStreamDecoder::new(2048);

        // Expect FRAME_HELLO on connect
        let hello = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(
            hello,
            CsclFrame::Hello {
                version: CSCL_VERSION,
                reply_req: true,
                local_mru: 2048,
                node_eid: None,
            }
        );

        // Reply with STATB's FRAME_HELLO
        let peer_hello = encode_frame(&CsclFrame::Hello {
            version: CSCL_VERSION,
            reply_req: false,
            local_mru: 2048,
            node_eid: Some("dtn://statb/".to_string()),
        });
        data_sock.write_all(&peer_hello).await.unwrap();

        // Read outbound FRAME_DATA with ACK_REQ=1 and acknowledge it
        let frame = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        let CsclFrame::Data {
            ack_req,
            seq,
            payload,
        } = frame
        else {
            panic!("expected FRAME_DATA, got {frame:?}");
        };
        assert!(ack_req);
        assert_eq!(&payload[..], b"Hello from STATA bundle!");
        data_sock
            .write_all(&encode_frame(&CsclFrame::Ack { seq }))
            .await
            .unwrap();

        // Send reverse FRAME_DATA (seq=7) and expect FRAME_ACK(seq=7)
        let rev = encode_frame(&CsclFrame::Data {
            ack_req: true,
            seq: 7,
            payload: Bytes::from_static(b"Hello from STATB response bundle!"),
        });
        data_sock.write_all(&rev).await.unwrap();
        let ack = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(ack, CsclFrame::Ack { seq: 7 });

        // Retransmit duplicate seq=7 -> must re-emit FRAME_ACK(7) without duplicate dispatch
        data_sock.write_all(&rev).await.unwrap();
        let ack_dup = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(ack_dup, CsclFrame::Ack { seq: 7 });

        // Send new FRAME_HELLO -> clears duplicate cache, so seq=7 is accepted again
        data_sock.write_all(&peer_hello).await.unwrap();
        data_sock.write_all(&rev).await.unwrap();
        let ack_after_hello = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(ack_after_hello, CsclFrame::Ack { seq: 7 });

        // Wait for DISCONNECT
        let disc_cmd = read_ctl_line(&mut reader).await;
        assert!(disc_cmd.contains("DISCONNECT"), "got {disc_cmd}");
        ctl_w.write_all(b"OK\r").await.unwrap();
        ctl_w.write_all(b"DISCONNECTED\r").await.unwrap();

        let mut dummy = [0u8; 1];
        let _ = reader.read(&mut dummy).await;
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: vec![PeerEntry {
            callsign: "STATB".into(),
            node_id: Some("dtn://statb/".parse().unwrap()),
        }],
        cscl: CsclConfig::default(),
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    let sink = MockSink::new();
    let received_bundles = sink.received_bundles.clone();
    let active_peers = sink.active_peers.clone();
    let transfer_outcomes = sink.transfer_outcomes.clone();

    let local_node: NodeId = "dtn://stata/".parse().unwrap();
    cla.on_register(Box::new(sink), &[local_node], None).await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    cla.connect_peer("STATB", None)
        .await
        .expect("connect succeeds");
    assert!(cla.is_connected().await);
    assert_eq!(active_peers.lock().await.len(), 1);

    let bundle_data = Bytes::from_static(b"Hello from STATA bundle!");
    let bundle_len = bundle_data.len() as u64;
    let mut stream = bundle_data;
    let peer_addr = dtnpm_cla_mercury_arq::callsign_to_cla_address("STATB");
    let bundle_id = Id {
        source: "dtn://stata/".parse().unwrap(),
        timestamp: CreationTimestamp::now(),
        fragment_info: None,
    };

    let res = cla
        .forward(None, &peer_addr, &bundle_id, bundle_len, &mut stream)
        .await
        .unwrap();
    assert!(matches!(res, ForwardBundleResult::Accepted));

    tokio::time::sleep(Duration::from_millis(200)).await;
    {
        let outcomes = transfer_outcomes.lock().await;
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].1, TransferOutcome::Completed);
    }
    {
        let rx = received_bundles.lock().await;
        // First dispatch + post-HELLO dispatch = 2 (duplicate before HELLO was suppressed)
        assert_eq!(rx.len(), 2);
        assert_eq!(&rx[0][..], b"Hello from STATB response bundle!");
        assert_eq!(&rx[1][..], b"Hello from STATB response bundle!");
    }

    cla.disconnect().await.expect("disconnect succeeds");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!cla.is_connected().await);
    assert_eq!(active_peers.lock().await.len(), 0);

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_forward_verifies_destination_and_dynamic_mru() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();
        let (mut data_r, mut data_w) = data_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("CONNECT STATA STATB") {
                cmd_buf.clear();
                ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                break;
            }
        }
        // Advertise a tight Peer MRU = 128 bytes
        let peer_hello = encode_frame(&CsclFrame::Hello {
            version: CSCL_VERSION,
            reply_req: false,
            local_mru: 128,
            node_eid: None,
        });
        data_w.write_all(&peer_hello).await.unwrap();

        let mut drain = [0u8; 64];
        while data_r.read(&mut drain).await.unwrap_or(0) > 0 {}
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig::default(),
        monitor_beacons: true,
        ..Config::default()
    };
    let cla = MercuryCla::new(config);
    cla.on_register(Box::new(MockSink::new()), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    cla.connect_peer("STATB", None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    let wrong_peer = dtnpm_cla_mercury_arq::callsign_to_cla_address("STATC");
    let bundle_id = Id {
        source: "dtn://stata/".parse().unwrap(),
        timestamp: CreationTimestamp::now(),
        fragment_info: None,
    };
    let payload = Bytes::from_static(b"wrong destination");
    let mut stream = payload.clone();
    let res = cla
        .forward(
            None,
            &wrong_peer,
            &bundle_id,
            payload.len() as u64,
            &mut stream,
        )
        .await
        .unwrap();
    assert!(matches!(res, ForwardBundleResult::NoNeighbour));

    // Exceeds local_mru (2048) -> PayloadTooLarge before buffering
    let peer_b = dtnpm_cla_mercury_arq::callsign_to_cla_address("STATB");
    let mut empty = Bytes::new();
    let too_big_local = 2049u64;
    let Err(err_local) = cla
        .forward(None, &peer_b, &bundle_id, too_big_local, &mut empty)
        .await
    else {
        panic!("expected PayloadTooLarge for > local_mru");
    };
    assert!(matches!(
        err_local,
        hardy_bpa::cla::Error::PayloadTooLarge {
            size: 2049,
            max: 2048
        }
    ));

    // Exceeds peer-advertised MRU (128) -> PayloadTooLarge with max = 128
    let payload_200 = Bytes::from(vec![0x42; 200]);
    let mut stream_200 = payload_200;
    let Err(err_peer) = cla
        .forward(None, &peer_b, &bundle_id, 200, &mut stream_200)
        .await
    else {
        panic!("expected PayloadTooLarge for > peer_mru");
    };
    assert!(matches!(
        err_peer,
        hardy_bpa::cla::Error::PayloadTooLarge {
            size: 200,
            max: 128
        }
    ));

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_cscl_backpressure_ping_pong_and_keepalive_fail() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (mut data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("CONNECT STATA STATB") {
                cmd_buf.clear();
                ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                break;
            }
        }

        let mut decoder = CsclStreamDecoder::new(2048);
        let _hello = read_next_cscl_frame(&mut data_sock, &mut decoder).await;

        // Send PING -> expect PONG with matching nonce
        data_sock
            .write_all(&encode_frame(&CsclFrame::Ping { nonce: 0x4242 }))
            .await
            .unwrap();
        let pong = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(pong, CsclFrame::Pong { nonce: 0x4242 });

        // Send BACKPRESSURE(5000ms) so outbound DATA is held until BACKPRESSURE(0)
        data_sock
            .write_all(&encode_frame(&CsclFrame::Backpressure { pause_ms: 5000 }))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        // Cancel backpressure -> DATA should now arrive immediately
        data_sock
            .write_all(&encode_frame(&CsclFrame::Backpressure { pause_ms: 0 }))
            .await
            .unwrap();

        let data_frame = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert!(matches!(data_frame, CsclFrame::Data { ack_req: true, .. }));

        // Ignore all upcoming keepalive PINGs; wait for CLA to issue DISCONNECT
        let mut ctl_tail = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            ctl_tail.push_str(&String::from_utf8_lossy(&buf[..n]));
            if ctl_tail.contains("DISCONNECT") {
                ctl_w.write_all(b"DISCONNECTED\r").await.unwrap();
                break;
            }
        }
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig {
            keepalive_idle: Some(Duration::from_millis(600)),
            keepalive_max_retries: 2,
            ack_rto: Duration::from_secs(30),
            ..CsclConfig::default()
        },
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    let sink = MockSink::new();
    let outcomes = sink.transfer_outcomes.clone();
    cla.on_register(Box::new(sink), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    cla.connect_peer("STATB", None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let peer_b = dtnpm_cla_mercury_arq::callsign_to_cla_address("STATB");
    let bundle_id = Id {
        source: "dtn://stata/".parse().unwrap(),
        timestamp: CreationTimestamp::now(),
        fragment_info: None,
    };
    let payload = Bytes::from_static(b"held by backpressure then sent");
    let mut stream = payload.clone();
    let res = cla
        .forward(None, &peer_b, &bundle_id, payload.len() as u64, &mut stream)
        .await
        .unwrap();
    assert!(matches!(res, ForwardBundleResult::Accepted));

    // Wait for keepalive retries to exhaust and tear down link
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!cla.is_connected().await);
    let recorded = outcomes.lock().await;
    assert!(
        recorded
            .iter()
            .any(|(id, o)| id == &bundle_id && *o == TransferOutcome::Failed)
    );

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_cscl_refused_withholds_ack_and_unacked_returns_sent() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (mut data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("CONNECT STATA STATB") {
                cmd_buf.clear();
                ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                break;
            }
        }

        let mut decoder = CsclStreamDecoder::new(2048);
        let _hello = read_next_cscl_frame(&mut data_sock, &mut decoder).await;

        // Send inbound DATA(ack_req=true, seq=9) which MockSink will refuse
        data_sock
            .write_all(&encode_frame(&CsclFrame::Data {
                ack_req: true,
                seq: 9,
                payload: Bytes::from_static(b"refuse me"),
            }))
            .await
            .unwrap();

        // Outbound unacknowledged DATA should have ack_req=false, seq=0
        let out = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(
            out,
            CsclFrame::Data {
                ack_req: false,
                seq: 0,
                payload: Bytes::from_static(b"best effort"),
            }
        );

        // Wait briefly to confirm no FRAME_ACK(9) was emitted
        let res = tokio::time::timeout(
            Duration::from_millis(150),
            read_next_cscl_frame(&mut data_sock, &mut decoder),
        )
        .await;
        assert!(res.is_err(), "no FRAME_ACK should be emitted when refused");
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig {
            ack_enabled: false,
            ..CsclConfig::default()
        },
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    let sink = MockSink::new();
    sink.refuse_dispatch.store(true, Ordering::SeqCst);
    cla.on_register(Box::new(sink), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    cla.connect_peer("STATB", None).await.unwrap();

    let peer_b = dtnpm_cla_mercury_arq::callsign_to_cla_address("STATB");
    let bundle_id = Id {
        source: "dtn://stata/".parse().unwrap(),
        timestamp: CreationTimestamp::now(),
        fragment_info: None,
    };
    let payload = Bytes::from_static(b"best effort");
    let mut stream = payload.clone();
    let res = cla
        .forward(None, &peer_b, &bundle_id, payload.len() as u64, &mut stream)
        .await
        .unwrap();
    assert!(matches!(res, ForwardBundleResult::Sent));

    tokio::time::sleep(Duration::from_millis(250)).await;
    cla.on_unregister().await;
}

#[tokio::test]
async fn test_wrong_and_connect_timeout_reset_state_and_tcp_drop_cleans_up() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (_data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        let mut connect_attempt = 0u8;
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            while let Some(pos) = cmd_buf.find('\r') {
                let line = cmd_buf[..pos].trim().to_string();
                cmd_buf.drain(..=pos);
                if line.starts_with("CONNECT ") {
                    connect_attempt += 1;
                    match connect_attempt {
                        1 => {
                            ctl_w.write_all(b"WRONG\r").await.unwrap();
                        }
                        2 => {}
                        _ => {
                            ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                            tokio::time::sleep(Duration::from_millis(120)).await;
                            return;
                        }
                    }
                }
            }
        }
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_millis(600)),
        grace_period: Some(Duration::from_secs(2)),
        disconnect_timeout: Some(Duration::from_secs(2)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig::default(),
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    let sink = MockSink::new();
    let active_peers = sink.active_peers.clone();
    cla.on_register(Box::new(sink), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    let err1 = cla.connect_peer("STATB", None).await.unwrap_err();
    assert!(matches!(err1, dtnpm_cla_mercury_arq::Error::Control(_)));

    let err2 = cla.connect_peer("STATB", None).await.unwrap_err();
    assert!(matches!(err2, dtnpm_cla_mercury_arq::Error::Timeout));
    tokio::time::sleep(Duration::from_millis(550)).await;

    cla.connect_peer("STATB", None).await.unwrap();
    assert!(cla.is_connected().await);
    assert_eq!(active_peers.lock().await.len(), 1);

    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!cla.is_connected().await);
    assert_eq!(active_peers.lock().await.len(), 0);

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_disconnect_times_out_within_five_seconds_on_stalled_tnc() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    let _server = tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (_data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("CONNECT STATA STATB") {
                cmd_buf.clear();
                ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                while let Ok(n) = ctl_r.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                }
                return;
            }
        }
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(2)),
        grace_period: Some(Duration::from_secs(2)),
        disconnect_timeout: Some(Duration::from_secs(2)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig::default(),
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    cla.on_register(Box::new(MockSink::new()), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    cla.connect_peer("STATB", None).await.unwrap();

    let start = tokio::time::Instant::now();
    let err = cla.disconnect().await.unwrap_err();
    let elapsed = start.elapsed();
    assert!(matches!(err, dtnpm_cla_mercury_arq::Error::Timeout));
    assert!(elapsed >= Duration::from_secs(2) && elapsed < Duration::from_secs(4));

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_cscl_rto_retransmission_backpressure_deferral_and_failure() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (mut data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("CONNECT STATA STATB") {
                cmd_buf.clear();
                ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                break;
            }
        }

        let mut decoder = CsclStreamDecoder::new(2048);
        let _hello = read_next_cscl_frame(&mut data_sock, &mut decoder).await;

        // Receive initial FRAME_DATA(seq)
        let first = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        let CsclFrame::Data {
            ack_req: true,
            seq: first_seq,
            payload: first_payload,
        } = first
        else {
            panic!("expected initial FRAME_DATA, got {first:?}");
        };

        // Immediately send BACKPRESSURE(1200ms) -> RTO (600ms) MUST be deferred during pause
        data_sock
            .write_all(&encode_frame(&CsclFrame::Backpressure { pause_ms: 1200 }))
            .await
            .unwrap();

        let during_bp = tokio::time::timeout(
            Duration::from_millis(900),
            read_next_cscl_frame(&mut data_sock, &mut decoder),
        )
        .await;
        assert!(
            during_bp.is_err(),
            "RTO retransmission must be deferred while backpressure is active"
        );

        // After backpressure expires, expect 2 retransmissions with identical seq and payload
        for _ in 0..2 {
            let retry = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
            assert_eq!(
                retry,
                CsclFrame::Data {
                    ack_req: true,
                    seq: first_seq,
                    payload: first_payload.clone(),
                }
            );
        }

        let mut drain = [0u8; 64];
        while data_sock.read(&mut drain).await.unwrap_or(0) > 0 {}
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig {
            ack_enabled: true,
            ack_rto: Duration::from_millis(600),
            ack_max_retries: 2,
            keepalive_idle: None,
            ..CsclConfig::default()
        },
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    let sink = MockSink::new();
    let outcomes = sink.transfer_outcomes.clone();
    cla.on_register(Box::new(sink), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    cla.connect_peer("STATB", None).await.unwrap();

    let peer_b = dtnpm_cla_mercury_arq::callsign_to_cla_address("STATB");
    let bundle_id = Id {
        source: "dtn://stata/".parse().unwrap(),
        timestamp: CreationTimestamp::now(),
        fragment_info: None,
    };
    let payload = Bytes::from_static(b"rto retry payload");
    let mut stream = payload.clone();
    let res = cla
        .forward(None, &peer_b, &bundle_id, payload.len() as u64, &mut stream)
        .await
        .unwrap();
    assert!(matches!(res, ForwardBundleResult::Accepted));

    // Wait for backpressure (1.2s) + 2 RTO retries + final expiry (500ms tick granularity)
    tokio::time::sleep(Duration::from_millis(4000)).await;

    let snap = cla.telemetry_snapshot().await;
    assert_eq!(snap.cscl_retransmissions, 2);
    let recorded = outcomes.lock().await;
    assert!(
        recorded
            .iter()
            .any(|(id, o)| id == &bundle_id && *o == TransferOutcome::Failed)
    );

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_cscl_half_duplex_keepalive_gated_by_ptt_and_buffer() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    let ping_received = Arc::new(AtomicBool::new(false));
    let ping_received_srv = ping_received.clone();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (mut data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("CONNECT STATA STATB") {
                cmd_buf.clear();
                ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                break;
            }
        }

        let mut decoder = CsclStreamDecoder::new(2048);
        let _hello = read_next_cscl_frame(&mut data_sock, &mut decoder).await;

        // Assert PTT ON + BUFFER 512 -> keepalive_idle (600ms) must NOT fire for 1.8s
        ctl_w.write_all(b"PTT ON\rBUFFER 512\r").await.unwrap();
        let while_tx = tokio::time::timeout(
            Duration::from_millis(1800),
            read_next_cscl_frame(&mut data_sock, &mut decoder),
        )
        .await;
        assert!(
            while_tx.is_err(),
            "FRAME_PING must be deferred while PTT is active or modem buffer > 0"
        );

        // Clear PTT and BUFFER -> FRAME_PING should now be emitted
        ctl_w.write_all(b"PTT OFF\rBUFFER 0\r").await.unwrap();
        let frame = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        if let CsclFrame::Ping { nonce } = frame {
            ping_received_srv.store(true, Ordering::SeqCst);
            data_sock
                .write_all(&encode_frame(&CsclFrame::Pong { nonce }))
                .await
                .unwrap();
        } else {
            panic!("expected FRAME_PING after PTT OFF, got {frame:?}");
        }

        let mut drain = [0u8; 64];
        while data_sock.read(&mut drain).await.unwrap_or(0) > 0 {}
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig {
            keepalive_idle: Some(Duration::from_millis(600)),
            keepalive_max_retries: 2,
            ..CsclConfig::default()
        },
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    cla.on_register(Box::new(MockSink::new()), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    cla.connect_peer("STATB", None).await.unwrap();

    // Wait through PTT ON window + PTT OFF PING/PONG exchange
    tokio::time::sleep(Duration::from_millis(2800)).await;
    assert!(ping_received.load(Ordering::SeqCst));
    assert!(cla.is_connected().await);

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_cscl_hello_reply_cooldown_and_invalid_eid_preserves_state() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (mut data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("CONNECT STATA STATB") {
                cmd_buf.clear();
                ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                break;
            }
        }

        let mut decoder = CsclStreamDecoder::new(2048);
        let initial_hello = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert!(matches!(
            initial_hello,
            CsclFrame::Hello {
                reply_req: true,
                ..
            }
        ));

        // Peer sends FRAME_HELLO(REPLY_REQ=1, MRU=1024) immediately -> within 10s cooldown,
        // CLA must update peer_mru=1024 and MUST NOT echo a redundant FRAME_HELLO(REPLY_REQ=0)
        data_sock
            .write_all(&encode_frame(&CsclFrame::Hello {
                version: CSCL_VERSION,
                reply_req: true,
                local_mru: 1024,
                node_eid: Some("dtn://statb/".to_string()),
            }))
            .await
            .unwrap();

        let echo_check = tokio::time::timeout(
            Duration::from_millis(200),
            read_next_cscl_frame(&mut data_sock, &mut decoder),
        )
        .await;
        assert!(
            echo_check.is_err(),
            "cooldown must suppress redundant FRAME_HELLO reply"
        );

        // Send DATA(seq=5) -> expect ACK(5)
        let data5 = encode_frame(&CsclFrame::Data {
            ack_req: true,
            seq: 5,
            payload: Bytes::from_static(b"seq5 payload"),
        });
        data_sock.write_all(&data5).await.unwrap();
        let ack5 = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(ack5, CsclFrame::Ack { seq: 5 });

        // Send malformed FRAME_HELLO with invalid BPv7 EID URI and MRU=512:
        // must be silently discarded without modifying peer_mru or clearing dedup cache!
        let bad_hello = encode_raw_envelope(
            FRAME_TYPE_HELLO,
            &[&[0x01, 0x80, 15, 0x02, 0x00][..], b"not-a-valid-eid"].concat(),
        );
        data_sock.write_all(&bad_hello).await.unwrap();

        // Re-send DATA(seq=5) -> must still be deduplicated (re-ACKed without 2nd dispatch)
        data_sock.write_all(&data5).await.unwrap();
        let ack5_dup = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(ack5_dup, CsclFrame::Ack { seq: 5 });

        let mut drain = [0u8; 64];
        while data_sock.read(&mut drain).await.unwrap_or(0) > 0 {}
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig {
            keepalive_idle: None,
            ..CsclConfig::default()
        },
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    let sink = MockSink::new();
    let received_bundles = sink.received_bundles.clone();
    cla.on_register(Box::new(sink), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    cla.connect_peer("STATB", None).await.unwrap();

    tokio::time::sleep(Duration::from_millis(600)).await;
    let snap = cla.telemetry_snapshot().await;
    assert_eq!(snap.peer_mru, Some(1024));
    assert_eq!(received_bundles.lock().await.len(), 1);

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_cscl_disconnect_drain_receives_data_and_ack_before_disconnected() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let (ctl_sock, _) = ctl_listener.accept().await.unwrap();
        let (mut data_sock, _) = data_listener.accept().await.unwrap();
        let (mut ctl_r, mut ctl_w) = ctl_sock.into_split();

        let mut buf = [0u8; 512];
        let mut cmd_buf = String::new();
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("CONNECT STATA STATB") {
                cmd_buf.clear();
                ctl_w.write_all(b"CONNECTED STATA STATB\r").await.unwrap();
                break;
            }
        }

        let mut decoder = CsclStreamDecoder::new(2048);
        let _hello = read_next_cscl_frame(&mut data_sock, &mut decoder).await;

        // Read outbound FRAME_DATA(seq)
        let CsclFrame::Data {
            ack_req: true, seq, ..
        } = read_next_cscl_frame(&mut data_sock, &mut decoder).await
        else {
            panic!("expected outbound FRAME_DATA");
        };

        // Wait for DISCONNECT command from CLA
        loop {
            let n = ctl_r.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            cmd_buf.push_str(&String::from_utf8_lossy(&buf[..n]));
            if cmd_buf.contains("DISCONNECT") {
                break;
            }
        }

        // Simulate Mercury's deferred drain: send reverse FRAME_DATA + FRAME_ACK *while* Disconnecting
        tokio::time::sleep(Duration::from_millis(300)).await;
        data_sock
            .write_all(&encode_frame(&CsclFrame::Data {
                ack_req: true,
                seq: 11,
                payload: Bytes::from_static(b"reply during mercury drain"),
            }))
            .await
            .unwrap();
        let rev_ack = read_next_cscl_frame(&mut data_sock, &mut decoder).await;
        assert_eq!(rev_ack, CsclFrame::Ack { seq: 11 });

        data_sock
            .write_all(&encode_frame(&CsclFrame::Ack { seq }))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;
        ctl_w.write_all(b"DISCONNECTED\r").await.unwrap();
    });

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig {
            keepalive_idle: None,
            ..CsclConfig::default()
        },
        monitor_beacons: true,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    let sink = MockSink::new();
    let received_bundles = sink.received_bundles.clone();
    let outcomes = sink.transfer_outcomes.clone();
    cla.on_register(Box::new(sink), &[], None).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    cla.connect_peer("STATB", None).await.unwrap();

    let peer_b = dtnpm_cla_mercury_arq::callsign_to_cla_address("STATB");
    let bundle_id = Id {
        source: "dtn://stata/".parse().unwrap(),
        timestamp: CreationTimestamp::now(),
        fragment_info: None,
    };
    let payload = Bytes::from_static(b"outbound before disconnect");
    let mut stream = payload.clone();
    let res = cla
        .forward(None, &peer_b, &bundle_id, payload.len() as u64, &mut stream)
        .await
        .unwrap();
    assert!(matches!(res, ForwardBundleResult::Accepted));

    // Immediately initiate disconnect while in-flight ACK and reverse bundle are still draining
    tokio::time::sleep(Duration::from_millis(50)).await;
    cla.disconnect()
        .await
        .expect("graceful drain disconnect succeeds");
    assert!(!cla.is_connected().await);

    {
        let rx = received_bundles.lock().await;
        assert_eq!(rx.len(), 1);
        assert_eq!(&rx[0][..], b"reply during mercury drain");
    }
    {
        let recorded = outcomes.lock().await;
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, bundle_id);
        assert_eq!(recorded[0].1, TransferOutcome::Completed);
    }

    cla.on_unregister().await;
}

#[tokio::test]
async fn test_initial_paused_and_immediate_resume_connects() {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let data_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctl_addr = ctl_listener.local_addr().unwrap();
    let data_addr = data_listener.local_addr().unwrap();

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig::default(),
        monitor_beacons: false,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    cla.set_initial_paused(true);

    let sink = MockSink::new();
    cla.on_register(Box::new(sink), &[], None).await;

    // While paused, the driver must not connect to the TNC ports.
    let pre_resume = tokio::time::timeout(Duration::from_millis(120), ctl_listener.accept()).await;
    assert!(
        pre_resume.is_err(),
        "driver must not connect while initial_paused is true"
    );

    // Resuming must break out of the 3600s dormant wait immediately and connect.
    cla.resume().await.expect("resume succeeds");
    let (ctl_res, data_res) = tokio::time::timeout(Duration::from_millis(500), async {
        tokio::join!(ctl_listener.accept(), data_listener.accept())
    })
    .await
    .expect("driver should connect immediately after resume");
    assert!(ctl_res.is_ok());
    assert!(data_res.is_ok());

    cla.pause().await.expect("pause succeeds");
    cla.on_unregister().await;
}

async fn read_ctl_until(
    ctl_sock: &mut tokio::net::TcpStream,
    expected: &[u8],
) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 256];
    tokio::time::timeout(Duration::from_secs(2), async {
        while !buf.windows(expected.len()).any(|w| w == expected) {
            let n = ctl_sock.read(&mut tmp).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "control socket closed before receiving {:?}",
                        String::from_utf8_lossy(expected)
                    ),
                ));
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        Ok(buf)
    })
    .await
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!(
                "timed out waiting for {:?}",
                String::from_utf8_lossy(expected)
            ),
        )
    })?
}

#[tokio::test]
async fn test_paused_inbound_connected_aborts_on_control_socket_only()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let ctl_listener = TcpListener::bind("127.0.0.1:0").await?;
    let data_listener = TcpListener::bind("127.0.0.1:0").await?;
    let ctl_addr = ctl_listener.local_addr()?;
    let data_addr = data_listener.local_addr()?;

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig {
            keepalive_idle: None,
            ..CsclConfig::default()
        },
        monitor_beacons: false,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    let sink = MockSink::new();
    cla.on_register(Box::new(sink), &[], None).await;

    let (ctl_accept, data_accept) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(ctl_listener.accept(), data_listener.accept())
    })
    .await?;
    let (mut ctl_sock, _) = ctl_accept?;
    let (mut data_sock, _) = data_accept?;

    // Drain initial TNC setup (`MYCALL ...\rBW...\rLISTEN ON\r`).
    let _ = read_ctl_until(&mut ctl_sock, b"LISTEN ON\r").await?;

    // Pause CLA and observe the first `ABORT\rDISCONNECT\rLISTEN OFF\r` on control socket.
    cla.pause().await?;
    let pause_bytes = read_ctl_until(&mut ctl_sock, b"ABORT\rDISCONNECT\rLISTEN OFF\r").await?;
    assert_eq!(pause_bytes.as_slice(), b"ABORT\rDISCONNECT\rLISTEN OFF\r");

    // Inject an unsolicited inbound CONNECTED while paused (simulating RF race before LISTEN OFF).
    ctl_sock.write_all(b"CONNECTED STATB STATA 2300\r").await?;
    ctl_sock.flush().await?;

    // Control socket MUST receive `ABORT\rDISCONNECT\rLISTEN OFF\r`.
    let abort_bytes = read_ctl_until(&mut ctl_sock, b"ABORT\rDISCONNECT\rLISTEN OFF\r").await?;
    assert_eq!(abort_bytes.as_slice(), b"ABORT\rDISCONNECT\rLISTEN OFF\r");

    // CSCL binary data socket MUST receive zero bytes (no ASCII leak, no FRAME_HELLO).
    let mut data_tmp = [0u8; 64];
    let data_read =
        tokio::time::timeout(Duration::from_millis(150), data_sock.read(&mut data_tmp)).await;
    assert!(
        data_read.is_err(),
        "expected zero bytes on CSCL data socket while paused, got {data_read:?}"
    );
    assert!(!cla.is_connected().await);

    cla.on_unregister().await;
    Ok(())
}

#[tokio::test]
async fn test_on_register_bpa_max_bundle_size_clamps_hello_and_rx_decoder_only()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    use std::num::NonZeroU64;

    let ctl_listener = TcpListener::bind("127.0.0.1:0").await?;
    let data_listener = TcpListener::bind("127.0.0.1:0").await?;
    let ctl_addr = ctl_listener.local_addr()?;
    let data_addr = data_listener.local_addr()?;

    let config = Config {
        my_callsign: "STATA".into(),
        require_callsign: false,
        control_addr: ctl_addr,
        data_addr,
        bandwidth: 2300,
        connect_timeout: Some(Duration::from_secs(5)),
        grace_period: Some(Duration::from_secs(5)),
        disconnect_timeout: Some(Duration::from_secs(5)),
        idle_timeout: None,
        peers: Vec::new(),
        cscl: CsclConfig {
            local_mru: 2048,
            max_tx_mru: None,
            keepalive_idle: None,
            ..CsclConfig::default()
        },
        monitor_beacons: false,
        ..Config::default()
    };

    let cla = MercuryCla::new(config);
    // Pre-registration declaration reflects configured local_mru (2048).
    assert_eq!(cla.cla_init().max_bundle_size, NonZeroU64::new(2048));

    let sink = MockSink::new();
    let received_bundles = sink.received_bundles.clone();
    // BPA folds a tighter 512-byte receive cap at registration.
    cla.on_register(Box::new(sink), &[], NonZeroU64::new(512))
        .await;

    let (ctl_accept, data_accept) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(ctl_listener.accept(), data_listener.accept())
    })
    .await?;
    let (mut ctl_sock, _) = ctl_accept?;
    let (mut data_sock, _) = data_accept?;

    async fn read_cscl_frame_timeout<R: AsyncReadExt + Unpin>(
        reader: &mut R,
        decoder: &mut CsclStreamDecoder,
    ) -> std::io::Result<CsclFrame> {
        let mut buf = [0u8; 2048];
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let n = reader.read(&mut buf).await?;
                if n == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "unexpected EOF while waiting for CSCL frame",
                    ));
                }
                let frames = decoder.push_bytes(&buf[..n]);
                if let Some(frame) = frames.into_iter().next() {
                    return Ok(frame);
                }
            }
        })
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "CSCL frame read timed out")
        })?
    }

    // Drain initial TNC setup (`MYCALL STATA\rBW2300\rLISTEN ON\r`).
    let _ = read_ctl_until(&mut ctl_sock, b"LISTEN ON\r").await?;

    // Establish an inbound session from STATB.
    ctl_sock.write_all(b"CONNECTED STATB STATA 2300\r").await?;
    ctl_sock.flush().await?;

    let mut decoder = CsclStreamDecoder::new(2048);

    // Driver MUST advertise the BPA-clamped receive MRU (512 B) in FRAME_HELLO.
    let hello = read_cscl_frame_timeout(&mut data_sock, &mut decoder).await?;
    assert_eq!(
        hello,
        CsclFrame::Hello {
            version: CSCL_VERSION,
            reply_req: true,
            local_mru: 512,
            node_eid: None,
        }
    );

    // Peer advertises a 2048 B MRU so outbound transfers up to 2048 B remain allowed.
    let peer_hello = encode_frame(&CsclFrame::Hello {
        version: CSCL_VERSION,
        reply_req: false,
        local_mru: 2048,
        node_eid: Some("dtn://statb/".to_string()),
    });
    data_sock.write_all(&peer_hello).await?;

    // Send a 513-byte inbound frame (over clamped 512 B receive MRU) followed by a valid 512-byte
    // frame: CsclStreamDecoder must silently discard seq=1 and dispatch/ACK only seq=2.
    let over_rx = encode_frame(&CsclFrame::Data {
        ack_req: true,
        seq: 1,
        payload: Bytes::from(vec![0xEE; 513]),
    });
    let ok_rx_payload = Bytes::from(vec![0x42; 512]);
    let ok_rx = encode_frame(&CsclFrame::Data {
        ack_req: true,
        seq: 2,
        payload: ok_rx_payload.clone(),
    });
    data_sock.write_all(&over_rx).await?;
    data_sock.write_all(&ok_rx).await?;
    data_sock.flush().await?;

    let ack = read_cscl_frame_timeout(&mut data_sock, &mut decoder).await?;
    assert_eq!(ack, CsclFrame::Ack { seq: 2 });

    {
        let rx = received_bundles.lock().await;
        assert_eq!(rx.len(), 1);
        assert_eq!(rx[0], ok_rx_payload);
    }

    // Outbound forward() MUST still permit 1024 B (> 512 B receive cap, <= 2048 B max_tx_mru).
    let peer_b = dtnpm_cla_mercury_arq::callsign_to_cla_address("STATB");
    let bundle_id = Id {
        source: "dtn://stata/".parse()?,
        timestamp: CreationTimestamp::now(),
        fragment_info: None,
    };
    let outbound_payload = Bytes::from(vec![0xAB; 1024]);
    let mut outbound_stream = outbound_payload.clone();
    let forward_res = cla
        .forward(
            None,
            &peer_b,
            &bundle_id,
            u64::try_from(outbound_payload.len())?,
            &mut outbound_stream,
        )
        .await?;
    assert!(matches!(forward_res, ForwardBundleResult::Accepted));

    let tx_frame = read_cscl_frame_timeout(&mut data_sock, &mut decoder).await?;
    let (tx_ack_req, tx_seq, tx_payload) = match tx_frame {
        CsclFrame::Data {
            ack_req,
            seq,
            payload,
        } => (ack_req, seq, payload),
        other => {
            return Err(format!("expected outbound FRAME_DATA, got {other:?}").into());
        }
    };
    assert!(tx_ack_req);
    assert_eq!(tx_payload, outbound_payload);
    data_sock
        .write_all(&encode_frame(&CsclFrame::Ack { seq: tx_seq }))
        .await?;

    // Outbound forward() still enforces effective_max_tx_mru() == 2048.
    let mut empty_stream = Bytes::new();
    let over_tx_res = cla
        .forward(None, &peer_b, &bundle_id, 2049, &mut empty_stream)
        .await;
    let over_tx_err = match over_tx_res {
        Err(err) => err,
        Ok(_) => return Err("expected PayloadTooLarge for 2049-byte outbound bundle".into()),
    };
    assert!(
        matches!(
            over_tx_err,
            hardy_bpa::cla::Error::PayloadTooLarge {
                size: 2049,
                max: 2048
            }
        ),
        "expected PayloadTooLarge(size=2049, max=2048), got {over_tx_err:?}"
    );

    cla.on_unregister().await;
    Ok(())
}
