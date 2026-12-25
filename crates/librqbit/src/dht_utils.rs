use std::{
    collections::{HashSet, VecDeque},
    net::SocketAddr,
    sync::Arc,
};

use crate::peer_info_reader::PeerInfo;
use anyhow::Context;
use futures::{Stream, StreamExt, stream::FuturesUnordered};
use tracing::{Instrument, debug, debug_span};

use crate::{
    peer_connection::PeerConnectionOptions, peer_info_reader, stream_connect::StreamConnector,
};
use librqbit_core::hash_id::Id20;

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum ReadMetainfoResult<Rx> {
    Found {
        info_bytes: PeerInfo,
        rx: Rx,
        seen: HashSet<SocketAddr>,
    },
    ChannelClosed {
        #[allow(dead_code)]
        seen: HashSet<SocketAddr>,
    },
}

pub async fn read_metainfo_from_peer_receiver<A: Stream<Item = SocketAddr> + Unpin>(
    peer_id: Id20,
    info_hash: Id20,
    buffers: Option<crate::peer_info_reader::PeerInfoBudget>,
    addrs_stream: A,
    peer_connection_options: Option<PeerConnectionOptions>,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
) -> ReadMetainfoResult<A> {
    discover(addrs_stream, |addr| {
        let buffers = buffers.clone();
        let connector = connector.clone();
        let client_name_and_version = client_name_and_version.clone();
        async move {
            peer_info_reader::read_metainfo_from_peer(
                addr,
                peer_id,
                info_hash,
                peer_connection_options,
                buffers,
                connector,
                client_name_and_version,
            )
            .instrument(debug_span!("read_metainfo_from_peer", ?addr))
            .await
            .with_context(|| format!("error reading metainfo from {addr}"))
        }
    })
    .await
}

const MAX_READERS: usize = 128;
const HISTORY: usize = 1024;

async fn discover<A, F>(mut addrs: A, read: impl Fn(SocketAddr) -> F) -> ReadMetainfoResult<A>
where
    A: Stream<Item = SocketAddr> + Unpin,
    F: std::future::Future<Output = anyhow::Result<PeerInfo>>,
{
    // Retain active addresses and a rolling history of completed attempts
    // for replay after resolution. Stop pulling peers while all slots are busy.
    let mut seen = HashSet::new();
    let mut recent = VecDeque::new();
    let mut unordered = FuturesUnordered::new();

    let mut addrs_completed = false;

    loop {
        if addrs_completed && unordered.is_empty() {
            return ReadMetainfoResult::ChannelClosed { seen };
        }

        tokio::select! {
            done = unordered.next(), if !unordered.is_empty() => {
                match done {
                    Some((_, Ok(info_bytes))) => return ReadMetainfoResult::Found { info_bytes, seen, rx: addrs },
                    Some((addr, Err(e))) => {
                        recent.push_back(addr);
                        if recent.len() > HISTORY {
                            seen.remove(&recent.pop_front().unwrap());
                        }
                        debug!("{:#}", e);
                    },
                    None => unreachable!()
                }
            }

            next_addr = addrs.next(), if !addrs_completed && unordered.len() < MAX_READERS => {
                match next_addr {
                    Some(addr) => {
                        if seen.insert(addr) {
                            let attempt = read(addr);
                            unordered.push(async move { (addr, attempt.await) });
                        }
                        continue;
                    },
                    None => {
                        addrs_completed = true;
                    },
                }
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use dht::{DhtBuilder, Id20};
    use librqbit_core::peer_id::generate_peer_id;

    use super::*;
    use std::{
        str::FromStr,
        sync::{Arc, Once},
    };

    #[tokio::test]
    async fn discovery_backpressures_and_forgets_old_failures() {
        use std::cell::Cell;
        let peers = || {
            futures::stream::iter((1..=3000).map(|port| SocketAddr::from(([127, 0, 0, 1], port))))
        };
        let pulled = Cell::new(0);
        let blocked = discover(peers().inspect(|_| pulled.set(pulled.get() + 1)), |_| {
            std::future::pending()
        });
        tokio::select! {
            biased;
            _ = blocked => panic!("readers still waiting"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(pulled.get(), MAX_READERS);
        let ReadMetainfoResult::ChannelClosed { seen } =
            discover(peers(), |_| async { anyhow::bail!("unavailable") }).await
        else {
            panic!()
        };
        assert_eq!(seen.len(), HISTORY);
    }

    static LOG_INIT: Once = Once::new();

    fn init_logging() {
        #[allow(unused_must_use)]
        LOG_INIT.call_once(|| {
            // pretty_env_logger::try_init();
        })
    }

    #[tokio::test]
    #[ignore]
    async fn read_metainfo_from_dht() {
        init_logging();

        let info_hash = Id20::from_str("cab507494d02ebb1178b38f2e9d7be299c86b862").unwrap();
        let dht = DhtBuilder::new().await.unwrap();

        let peer_rx = dht.get_peers(info_hash, None);
        let peer_id = generate_peer_id(b"-xx1234-");
        match read_metainfo_from_peer_receiver(
            peer_id,
            info_hash,
            None,
            peer_rx,
            None,
            Arc::new(StreamConnector::new(Default::default()).await.unwrap()),
            crate::client_name_and_version().to_owned(),
        )
        .await
        {
            ReadMetainfoResult::Found { info_bytes, .. } => dbg!(info_bytes),
            ReadMetainfoResult::ChannelClosed { .. } => todo!("should not have happened"),
        };
    }
}
