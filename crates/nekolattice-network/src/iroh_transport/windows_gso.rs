//! Check for silent drops of segmented UDP sends on Windows direct endpoints.
//! A successful socket call alone doesn't establish delivery. Exercise the
//! same iroh stack in both directions over loopback only.

use std::future::Future;
use std::net::Ipv4Addr;
use std::time::Duration;

use iroh::endpoint::presets;
use iroh::{Endpoint, EndpointAddr, RelayMode};
use tokio::sync::OnceCell;
use tokio::time::timeout;

const ALPN: &[u8] = b"nekolattice/local-gso-check";
const BUDGET: Duration = Duration::from_millis(200);
const PAYLOAD_LEN: usize = 32 * 1024 + 1;

type ProbeResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub(super) async fn supported() -> bool {
    // Only the first direct bind pays for the check. All callers share its result.
    static SUPPORTED: OnceCell<bool> = OnceCell::const_new();
    *SUPPORTED.get_or_init(|| check(round_trip())).await
}

async fn check(probe: impl Future<Output = ProbeResult<bool>>) -> bool {
    matches!(timeout(BUDGET, probe).await, Ok(Ok(true)))
}

async fn local_endpoint() -> ProbeResult<Endpoint> {
    Ok(Endpoint::builder(presets::Minimal)
        .clear_ip_transports()
        .bind_addr((Ipv4Addr::LOCALHOST, 0))?
        .relay_mode(RelayMode::Disabled)
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await?)
}

async fn round_trip() -> ProbeResult<bool> {
    let (server, client) = tokio::try_join!(local_endpoint(), local_endpoint())?;
    let addr = server
        .bound_sockets()
        .into_iter()
        .find(|addr| addr.ip().is_loopback())
        .ok_or("no loopback socket")?;
    let target = EndpointAddr::new(server.id()).with_ip_addr(addr);
    let accept = async {
        let incoming = server.accept().await.ok_or("probe endpoint closed")?;
        ProbeResult::Ok(incoming.await?)
    };
    let connect = async { ProbeResult::Ok(client.connect(target, ALPN).await?) };
    let (sender, receiver) = tokio::try_join!(connect, accept)?;
    if receiver.remote_id() != client.id() {
        return Ok(false);
    }

    // A small echo can fit in one datagram and miss the stall entirely.
    let payload = vec![0x5a; PAYLOAD_LEN];
    let (mut upload, mut reply) = sender.open_bi().await?;
    upload.write_all(&payload).await?;
    upload.finish()?;
    let (mut echo, mut request) = receiver.accept_bi().await?;
    let bytes = request.read_to_end(PAYLOAD_LEN).await?;
    if bytes != payload {
        return Ok(false);
    }
    echo.write_all(&bytes).await?;
    echo.finish()?;
    // Retransmission can mask a dropped batch.
    Ok(reply.read_to_end(PAYLOAD_LEN).await? == payload
        && sender.stats().lost_packets == 0
        && receiver.stats().lost_packets == 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{pending, ready};

    #[tokio::test(start_paused = true)]
    async fn only_a_successful_probe_allows_offload() {
        assert!(check(ready(Ok(true))).await);
        assert!(!check(ready(Ok(false))).await);
        assert!(!check(ready(Err("loopback unavailable".into()))).await);
        assert!(!check(pending()).await);
    }
}
