//! Async TCP table collection and connection lifecycle event generation.

use afterimage_core::{TcpConnection, TcpConnectionIdentity, TcpEvent};
use afterimage_platform::{TcpTableSnapshot, TcpTableSource};
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::mpsc, task::JoinError, time};
use tokio_util::sync::CancellationToken;

/// Default TCP inventory refresh interval.
pub const DEFAULT_NETWORK_POLL_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub enum NetworkCollectorError {
    QueryTask(JoinError),
}

impl std::fmt::Display for NetworkCollectorError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::QueryTask(error) => write!(formatter, "TCP table query task failed: {error}"),
        }
    }
}
impl std::error::Error for NetworkCollectorError {}

/// Polls IPv4 and IPv6 TCP tables off the async executor and publishes normalized events.
pub struct NetworkCollector {
    source: Option<TcpTableSource>,
    previous: HashMap<TcpConnectionIdentity, TcpConnection>,
    poll_interval: Duration,
}

impl NetworkCollector {
    pub fn new(poll_interval: Duration) -> Self {
        Self {
            source: Some(TcpTableSource::new()),
            previous: HashMap::new(),
            poll_interval: poll_interval.max(Duration::from_millis(100)),
        }
    }

    /// Runs until cancelled or the receiver is dropped. A system query in progress is joined before return.
    pub async fn run(
        mut self,
        sender: mpsc::Sender<TcpEvent>,
        cancellation: CancellationToken,
    ) -> Result<(), NetworkCollectorError> {
        let mut interval = time::interval(self.poll_interval);
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { _ = cancellation.cancelled() => return Ok(()), _ = interval.tick() => {} }
            let mut source = self
                .source
                .take()
                .expect("TCP table source is restored after each query");
            let mut query = tokio::task::spawn_blocking(move || {
                let snapshot = source.refresh();
                (source, snapshot)
            });
            let (source, snapshot) = tokio::select! {
                _ = cancellation.cancelled() => { let _ = query.await; return Ok(()); }
                result = &mut query => result.map_err(NetworkCollectorError::QueryTask)?,
            };
            self.source = Some(source);
            let observed_at_ms = now_ms();
            for event in diff_connections(&mut self.previous, snapshot, observed_at_ms) {
                tokio::select! {
                    _ = cancellation.cancelled() => return Ok(()),
                    result = sender.send(event) => if result.is_err() { return Ok(()); },
                }
            }
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

/// Produces connection lifecycle changes. Families that failed collection retain their last known rows.
pub fn diff_connections(
    previous: &mut HashMap<TcpConnectionIdentity, TcpConnection>,
    snapshot: TcpTableSnapshot,
    observed_at_ms: u64,
) -> Vec<TcpEvent> {
    let unavailable: HashSet<_> = snapshot
        .warnings
        .iter()
        .filter_map(|warning| warning.family)
        .collect();
    let mut next = HashMap::with_capacity(snapshot.connections.len() + previous.len());
    let mut events = Vec::new();

    for connection in snapshot.connections {
        let identity = connection.identity.clone();
        let event = if previous.contains_key(&identity) {
            TcpEvent::Updated {
                observed_at_ms,
                connection: connection.clone(),
            }
        } else {
            TcpEvent::Opened {
                observed_at_ms,
                connection: connection.clone(),
            }
        };
        previous.remove(&identity);
        next.insert(identity, connection);
        events.push(event);
    }

    for (identity, connection) in previous.drain() {
        if unavailable.contains(&identity.family) {
            next.insert(identity, connection);
        } else {
            events.push(TcpEvent::Closed {
                observed_at_ms,
                connection,
            });
        }
    }
    *previous = next;
    events.sort_by_key(|event| match event {
        TcpEvent::Opened { connection, .. } => (connection.identity.clone(), 0),
        TcpEvent::Updated { connection, .. } => (connection.identity.clone(), 1),
        TcpEvent::Closed { connection, .. } => (connection.identity.clone(), 2),
        TcpEvent::CollectionStatus { .. } => unreachable!("status is appended after sorting"),
    });
    events.push(TcpEvent::CollectionStatus {
        observed_at_ms,
        warnings: snapshot
            .warnings
            .into_iter()
            .map(|warning| match warning.family {
                Some(family) => {
                    format!("{} table unavailable: {}", family.label(), warning.message)
                }
                None => warning.message,
            })
            .collect(),
    });
    events
}

#[cfg(test)]
mod tests {
    use super::diff_connections;
    use afterimage_core::{TcpConnection, TcpConnectionIdentity, TcpEvent, TcpFamily, TcpState};
    use afterimage_platform::{TcpTableSnapshot, TcpTableWarning};
    use std::{
        collections::HashMap,
        net::{IpAddr, Ipv4Addr, Ipv6Addr},
    };

    fn v4(state: TcpState) -> TcpConnection {
        TcpConnection {
            identity: TcpConnectionIdentity {
                family: TcpFamily::Ipv4,
                local_addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
                local_scope_id: 0,
                local_port: 51000,
                remote_addr: IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
                remote_scope_id: 0,
                remote_port: 443,
                owning_pid: Some(44),
            },
            state,
        }
    }
    fn v6() -> TcpConnection {
        TcpConnection {
            identity: TcpConnectionIdentity {
                family: TcpFamily::Ipv6,
                local_addr: IpAddr::V6(Ipv6Addr::LOCALHOST),
                local_scope_id: 0,
                local_port: 51001,
                remote_addr: IpAddr::V6(Ipv6Addr::LOCALHOST),
                remote_scope_id: 0,
                remote_port: 443,
                owning_pid: None,
            },
            state: TcpState::Listen,
        }
    }

    #[test]
    fn detects_open_update_and_close() {
        let mut previous = HashMap::new();
        let first = diff_connections(
            &mut previous,
            TcpTableSnapshot {
                connections: vec![v4(TcpState::SynSent)],
                warnings: vec![],
            },
            1,
        );
        assert!(
            matches!(first.as_slice(), [TcpEvent::Opened { .. }, TcpEvent::CollectionStatus { warnings, .. }] if warnings.is_empty())
        );
        let update = diff_connections(
            &mut previous,
            TcpTableSnapshot {
                connections: vec![v4(TcpState::Established)],
                warnings: vec![],
            },
            2,
        );
        assert!(matches!(
            update.as_slice(),
            [
                TcpEvent::Updated {
                    connection: TcpConnection {
                        state: TcpState::Established,
                        ..
                    },
                    ..
                },
                TcpEvent::CollectionStatus { .. }
            ]
        ));
        let close = diff_connections(&mut previous, TcpTableSnapshot::default(), 3);
        assert!(matches!(
            close.as_slice(),
            [TcpEvent::Closed { .. }, TcpEvent::CollectionStatus { .. }]
        ));
        assert!(previous.is_empty());
    }

    #[test]
    fn unavailable_family_retains_rows_and_does_not_emit_false_close() {
        let mut previous = HashMap::new();
        let _ = diff_connections(
            &mut previous,
            TcpTableSnapshot {
                connections: vec![v4(TcpState::Listen), v6()],
                warnings: vec![],
            },
            1,
        );
        let partial = diff_connections(
            &mut previous,
            TcpTableSnapshot {
                connections: vec![],
                warnings: vec![TcpTableWarning {
                    family: Some(TcpFamily::Ipv6),
                    message: "access denied".into(),
                }],
            },
            2,
        );
        assert_eq!(partial.len(), 2);
        assert!(matches!(
            partial[0],
            TcpEvent::Closed {
                connection: TcpConnection {
                    identity: TcpConnectionIdentity {
                        family: TcpFamily::Ipv4,
                        ..
                    },
                    ..
                },
                ..
            }
        ));
        assert!(
            matches!(partial[1], TcpEvent::CollectionStatus { ref warnings, .. } if warnings.len() == 1)
        );
        assert_eq!(previous.len(), 1);
        assert!(previous
            .keys()
            .all(|identity| identity.family == TcpFamily::Ipv6));
    }
}
