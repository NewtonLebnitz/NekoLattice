use nekolattice_network::iroh_transport::{iroh_connect, IrohServer};
use std::io::{Read, Write};
use std::time::{Duration, Instant};

#[path = "../src/iroh_transport/windows_gso.rs"]
mod windows_gso;

fn probe() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let start = Instant::now();
        let (a, b, c) = tokio::join!(
            windows_gso::supported(),
            windows_gso::supported(),
            windows_gso::supported()
        );
        assert_eq!(a, b);
        assert_eq!(b, c);
        let cold = start.elapsed().as_micros();
        let start = Instant::now();
        for _ in 0..10000 {
            assert_eq!(a, windows_gso::supported().await);
        }
        println!(
            "probe enabled={a} cold_us={cold} cache_10000_us={}",
            start.elapsed().as_micros()
        );
    });
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("probe") {
        return probe();
    }
    let cases = [(32, 1), (1024, 6), (1048576, 6), (8 * 1048576, 3)];
    let t = Instant::now();
    let server = IrohServer::bind_direct_only().unwrap();
    let dest = server.ticket_endpoint(false).unwrap();
    assert!(dest.relay_url.is_none());
    let bound = t.elapsed().as_micros();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut peer = server
                .accept_transfer_stream_with_deadline(Duration::from_secs(12))
                .unwrap()
                .unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(12)))
                .unwrap();
            for (n, rounds) in cases {
                let mut buf = vec![0; n];
                for _ in 0..rounds {
                    peer.read_exact(&mut buf).unwrap();
                    peer.write_all(&buf).unwrap();
                }
            }
        });
        let mut client = iroh_connect(&dest).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(12)))
            .unwrap();
        for (n, rounds) in cases {
            let mut data: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
            let mut echo = vec![0; n];
            for j in 0..rounds {
                data[0] = j as u8;
                let sent = Instant::now();
                client.write_all(&data).unwrap();
                client.read_exact(&mut echo).unwrap();
                let elapsed = sent.elapsed().as_micros();
                assert!(data == echo);
                if n == 32 {
                    println!(
                        "startup bind_us={bound} first_us={}",
                        t.elapsed().as_micros()
                    );
                }
                println!("echo bytes={n} us={elapsed}");
            }
        }
    });
}
