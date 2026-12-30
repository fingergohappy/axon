//! Listeners that wait for their address.
//!
//! A laptop changes its network, a router gives out another address, Tailscale
//! connects long after the start. The daemon goes on without the listener then,
//! because the socket on this machine and the windows do not depend on it.
use crate::{Api, Mesh};
use anyhow::Result;
use axum::{Json, extract::State};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io,
    net::{SocketAddr, UdpSocket},
    sync::Mutex,
    time::Duration,
};

/// Both a try to listen and a look at an address take next to no time.
const RETRY: Duration = Duration::from_secs(3);

/// The keys in config.toml.
pub(crate) const TCP: &str = "listen";
#[cfg(feature = "quic")]
pub(crate) const QUIC: &str = "quic_listen";

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Listener {
    key: &'static str,
    address: String,
    /// What is wrong and what to do. None if it listens.
    problem: Option<String>,
}

#[derive(Default)]
pub(crate) struct Listening(Mutex<BTreeMap<&'static str, Listener>>);

impl Listening {
    #[cfg(all(test, feature = "quic"))]
    pub(crate) fn is_well(&self, key: &str) -> Option<bool> {
        Some(self.0.lock().unwrap().get(key)?.problem.is_none())
    }

    /// Logs only what is new.
    fn set(&self, key: &'static str, address: &str, problem: Option<String>) {
        let mut all = self.0.lock().unwrap();
        let old = all.get(key).and_then(|old| old.problem.clone());
        match &problem {
            Some(problem) if old.as_ref() != Some(problem) => {
                tracing::warn!("not listening on {address}: {problem}");
            }
            None if old.is_some() => tracing::info!("listening on {address} now"),
            _ => {}
        }
        let address = address.to_owned();
        all.insert(
            key,
            Listener {
                key,
                address,
                problem,
            },
        );
    }
}

pub(crate) async fn list(State(m): State<Mesh>) -> Api<Vec<Listener>> {
    Ok(Json(
        m.listening.0.lock().unwrap().values().cloned().collect(),
    ))
}

fn problem(key: &str, error: &anyhow::Error) -> String {
    let choose = match key {
        TCP => "To choose another one: axon pair",
        _ => "Or change quic_listen in config.toml and run: axon service restart",
    };
    match error.downcast_ref::<io::Error>().map(io::Error::kind) {
        Some(io::ErrorKind::AddrNotAvailable) => format!(
            "this machine does not have that address now. Axon listens there as soon as it is back. {choose}"
        ),
        Some(io::ErrorKind::AddrInUse) => format!(
            "another program uses that port. Axon listens there as soon as it is free. Or change {key} in config.toml and run: axon service restart"
        ),
        _ => format!("{error}. Correct {key} in config.toml and run: axon service restart"),
    }
}

/// Goes on with the first try until it works. None if the daemon stops first.
pub(crate) async fn wait<T, F: Future<Output = Result<T>>>(
    m: &Mesh,
    key: &'static str,
    address: &str,
    mut tried: Result<T>,
    mut again: impl FnMut() -> F,
) -> Option<T> {
    let mut stop = m.stop.clone();
    loop {
        match tried {
            Ok(listener) => {
                m.listening.set(key, address, None);
                return Some(listener);
            }
            Err(error) => m.listening.set(key, address, Some(problem(key, &error))),
        }
        tokio::select! {
            _ = stop.wait_for(|stop| *stop) => return None,
            _ = tokio::time::sleep(RETRY) => {}
        }
        tried = again().await;
    }
}

/// Ends when this machine does not have the address any more. Not every system
/// lets an old listener work again when the address is back, so the caller has
/// to make a new one.
pub(crate) async fn is_gone(at: Option<SocketAddr>) {
    let at = at.filter(|at| !at.ip().is_loopback() && !at.ip().is_unspecified());
    let Some(mut at) = at else {
        return std::future::pending().await;
    };
    at.set_port(0);
    loop {
        tokio::time::sleep(RETRY).await;
        let probe = UdpSocket::bind(at);
        if probe.is_err_and(|error| error.kind() == io::ErrorKind::AddrNotAvailable) {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peers::tests::node;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn a_port_in_use_is_taken_when_it_is_free() -> Result<()> {
        let (_dir, m, _stop) = node("a", "b", "http://127.0.0.1:1".into())?;
        let other = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = other.local_addr()?.to_string();
        let mut count = 0;
        let bind = || async { Ok(TcpListener::bind(&address).await?) };
        let tried = bind().await;
        let mut other = Some(other);
        let again = || {
            count += 1;
            let problem = m.listening.0.lock().unwrap()[TCP].problem.clone();
            assert!(problem.unwrap().contains("another program"));
            other.take();
            bind()
        };
        let waiting = wait(&m, TCP, &address, tried, again);
        let listener = tokio::time::timeout(10 * RETRY, waiting).await?.unwrap();
        assert_eq!(listener.local_addr()?.to_string(), address);
        // Something else can have the port for a moment.
        assert!(count >= 1);
        let all = list(State(m.clone())).await.ok().unwrap().0;
        assert_eq!((all[0].key, &all[0].problem), (TCP, &None));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn only_an_address_that_is_missing_is_gone() {
        let is_gone = async |at: &str| {
            let at = is_gone(Some(at.parse().unwrap()));
            tokio::time::timeout(4 * RETRY, at).await.is_ok()
        };
        assert!(is_gone("192.0.2.1:7420").await);
        assert!(!is_gone("127.0.0.1:7420").await && !is_gone("0.0.0.0:7420").await);
    }

    #[tokio::test]
    async fn an_address_of_another_machine_does_not_hold_up_the_end() -> Result<()> {
        let (_dir, m, stop) = node("a", "b", "http://127.0.0.1:1".into())?;
        // TEST-NET-1, which no machine has.
        let address = "192.0.2.1:7420";
        let bind = || async { Ok(TcpListener::bind(address).await?) };
        let tried = bind().await;
        let waiting = wait(&m, TCP, address, tried, bind);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        let all = list(State(m.clone())).await.ok().unwrap().0;
        let problem = all[0].problem.as_deref().unwrap();
        assert!(problem.contains("does not have that address"), "{problem}");
        assert!(problem.contains("axon pair"), "{problem}");
        stop.send_replace(true);
        assert!(waiting.await.is_none());
        Ok(())
    }
}
