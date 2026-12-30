//! Compare local direct transfers with the two iroh transport settings.
//! Test data only. The timer excludes endpoint setup and the handshake.
use iroh::{
    endpoint::{presets, QuicTransportConfig},
    Endpoint, RelayMode, Watcher as _,
};
use std::time::{Duration, Instant};
use tokio::time::timeout;

const ALPN: &[u8] = b"nekodrop/1";
const LIMIT: Duration = Duration::from_secs(5);

async fn endpoint(gso: bool) -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .alpns(vec![ALPN.to_vec()])
        .relay_mode(RelayMode::Disabled)
        .transport_config(
            QuicTransportConfig::builder()
                .enable_segmentation_offload(gso)
                .build(),
        )
        .bind()
        .await
        .unwrap()
}

async fn sample(gso: bool, payload: &[u8]) {
    let server = endpoint(gso).await;
    let client = endpoint(gso).await;
    let mut watch = server.watch_addr();
    let addr = timeout(LIMIT, async {
        loop {
            let addr = watch.get();
            if !addr.addrs.is_empty() {
                return addr;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("local addresses");
    let (sender, receiver) = tokio::join!(client.connect(addr, ALPN), async {
        server.accept().await.unwrap().await
    });
    let (sender, receiver) = (sender.unwrap(), receiver.unwrap());
    let (mut tx, mut rx) = sender.open_bi().await.unwrap();
    let mut buf = vec![0; payload.len()];
    let mut echo = vec![0; payload.len()];
    let start = Instant::now();
    let result = timeout(LIMIT, async {
        let upload = async {
            tx.write_all(payload).await.unwrap();
            rx.read_exact(&mut echo).await.unwrap();
        };
        let reply = async {
            let (mut tx, mut rx) = receiver.accept_bi().await.unwrap();
            rx.read_exact(&mut buf).await.unwrap();
            tx.write_all(&buf).await.unwrap();
            tx.finish().unwrap();
        };
        tokio::join!(upload, reply);
    })
    .await;
    let elapsed = start.elapsed().as_micros();
    if result.is_ok() {
        assert_eq!(buf.len(), payload.len());
        assert!(buf == payload && echo == payload);
        println!("sample gso={gso} bytes={} us={elapsed}", payload.len());
    } else {
        println!("sample gso={gso} bytes={} timeout", payload.len());
        assert!(gso, "transfer timed out with the workaround");
    }
    sender.close(0u32.into(), b"done");
    receiver.close(0u32.into(), b"done");
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    for size in [1024, 1024 * 1024] {
        let payload: Vec<u8> = (0..=u8::MAX).cycle().take(size).collect();
        for i in 0..6 {
            sample(i % 2 == 0, &payload).await;
            sample(i % 2 != 0, &payload).await;
        }
    }
}
