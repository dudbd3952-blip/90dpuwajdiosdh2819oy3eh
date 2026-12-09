use std::net::SocketAddr;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkState {
    Disconnected,
    Connecting,
    Connected,
    Disconnecting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionError {
    InvalidState,
    PeerMismatch,
}

pub struct NetworkStatus {
    state: NetworkState,
    peer: Option<SocketAddr>,
    last_activity: Option<Instant>,
    session_timeouts: u64,
}

impl NetworkStatus {
    pub fn new() -> Self {
        Self {
            state: NetworkState::Disconnected,
            peer: None,
            last_activity: None,
            session_timeouts: 0,
        }
    }

    pub fn state(&self) -> NetworkState {
        self.state
    }

    pub fn peer(&self) -> Option<SocketAddr> {
        self.peer
    }

    pub fn session_timeouts(&self) -> u64 {
        self.session_timeouts
    }

    pub fn begin_connect(&mut self, peer: SocketAddr) -> Result<(), TransitionError> {
        if self.state != NetworkState::Disconnected {
            return Err(TransitionError::InvalidState);
        }

        self.peer = Some(peer);
        self.last_activity = None;
        self.state = NetworkState::Connecting;
        Ok(())
    }

    pub fn mark_connected(&mut self, peer: SocketAddr) -> Result<(), TransitionError> {
        if self.peer != Some(peer) {
            return Err(TransitionError::PeerMismatch);
        }

        if self.state != NetworkState::Connecting {
            return Err(TransitionError::InvalidState);
        }

        self.state = NetworkState::Connected;
        self.last_activity = Some(Instant::now());
        Ok(())
    }

    pub fn refresh_activity(&mut self, peer: SocketAddr) -> bool {
        if !self.is_connected_peer(peer) {
            return false;
        }

        self.last_activity = Some(Instant::now());
        true
    }

    pub fn expire_if_inactive(&mut self, timeout: Duration) -> bool {
        if self.state != NetworkState::Connected {
            return false;
        }

        let Some(last_activity) = self.last_activity else {
            return false;
        };

        if last_activity.elapsed() < timeout {
            return false;
        }

        self.clear_session();
        self.session_timeouts = self.session_timeouts.saturating_add(1);
        true
    }

    pub fn begin_disconnect(&mut self, peer: SocketAddr) -> Result<(), TransitionError> {
        if self.peer != Some(peer) {
            return Err(TransitionError::PeerMismatch);
        }

        if self.state != NetworkState::Connected {
            return Err(TransitionError::InvalidState);
        }

        self.state = NetworkState::Disconnecting;
        Ok(())
    }

    pub fn finish_disconnect(&mut self, peer: SocketAddr) -> Result<(), TransitionError> {
        if self.peer != Some(peer) {
            return Err(TransitionError::PeerMismatch);
        }

        if self.state != NetworkState::Disconnecting {
            return Err(TransitionError::InvalidState);
        }

        self.clear_session();
        Ok(())
    }

    pub fn is_connected_peer(&self, peer: SocketAddr) -> bool {
        self.state == NetworkState::Connected && self.peer == Some(peer)
    }

    fn clear_session(&mut self) {
        self.state = NetworkState::Disconnected;
        self.peer = None;
        self.last_activity = None;
    }
}

impl Default for NetworkStatus {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_peer() -> SocketAddr {
        "127.0.0.1:9000".parse().unwrap()
    }

    fn other_peer() -> SocketAddr {
        "127.0.0.1:9001".parse().unwrap()
    }

    #[test]
    fn network_starts_disconnected_without_peer() {
        let network = NetworkStatus::new();
        assert_eq!(network.state(), NetworkState::Disconnected);
        assert_eq!(network.peer(), None);
        assert_eq!(network.session_timeouts(), 0);
    }

    #[test]
    fn completes_connection_handshake() {
        let peer = test_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        assert_eq!(network.state(), NetworkState::Connecting);
        assert_eq!(network.peer(), Some(peer));

        network.mark_connected(peer).unwrap();
        assert_eq!(network.state(), NetworkState::Connected);
        assert!(network.is_connected_peer(peer));
    }

    #[test]
    fn completes_disconnect_handshake() {
        let peer = test_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        network.mark_connected(peer).unwrap();
        network.begin_disconnect(peer).unwrap();
        assert_eq!(network.state(), NetworkState::Disconnecting);

        network.finish_disconnect(peer).unwrap();
        assert_eq!(network.state(), NetworkState::Disconnected);
        assert_eq!(network.peer(), None);
    }

    #[test]
    fn rejects_second_peer_during_active_session() {
        let peer = test_peer();
        let other = other_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        assert_eq!(
            network.begin_connect(other),
            Err(TransitionError::InvalidState)
        );
        assert_eq!(network.peer(), Some(peer));
    }

    #[test]
    fn rejects_wrong_peer_confirmation() {
        let peer = test_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        assert_eq!(
            network.mark_connected(other_peer()),
            Err(TransitionError::PeerMismatch)
        );
        assert_eq!(network.state(), NetworkState::Connecting);
    }

    #[test]
    fn rejects_data_from_unconnected_peer() {
        let peer = test_peer();
        let other = other_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        network.mark_connected(peer).unwrap();

        assert!(network.is_connected_peer(peer));
        assert!(!network.is_connected_peer(other));
    }

    #[test]
    fn refreshes_activity_only_for_active_peer() {
        let peer = test_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        network.mark_connected(peer).unwrap();

        assert!(network.refresh_activity(peer));
        assert!(!network.refresh_activity(other_peer()));
    }

    #[test]
    fn expires_inactive_session_and_releases_peer() {
        let peer = test_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        network.mark_connected(peer).unwrap();

        assert!(network.expire_if_inactive(Duration::ZERO));
        assert_eq!(network.state(), NetworkState::Disconnected);
        assert_eq!(network.peer(), None);
        assert_eq!(network.session_timeouts(), 1);
    }

    #[test]
    fn does_not_expire_session_before_timeout() {
        let peer = test_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        network.mark_connected(peer).unwrap();

        assert!(!network.expire_if_inactive(Duration::from_secs(3600)));
        assert_eq!(network.state(), NetworkState::Connected);
    }

    #[test]
    fn accepts_new_peer_after_timeout() {
        let peer = test_peer();
        let other = other_peer();
        let mut network = NetworkStatus::new();

        network.begin_connect(peer).unwrap();
        network.mark_connected(peer).unwrap();
        assert!(network.expire_if_inactive(Duration::ZERO));

        network.begin_connect(other).unwrap();
        network.mark_connected(other).unwrap();

        assert!(network.is_connected_peer(other));
        assert!(!network.is_connected_peer(peer));
    }

    #[test]
    fn rejects_invalid_state_transitions() {
        let peer = test_peer();
        let mut network = NetworkStatus::new();

        assert_eq!(
            network.mark_connected(peer),
            Err(TransitionError::PeerMismatch)
        );

        network.begin_connect(peer).unwrap();
        assert_eq!(
            network.begin_disconnect(peer),
            Err(TransitionError::InvalidState)
        );
    }
}
