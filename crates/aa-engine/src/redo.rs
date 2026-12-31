//! When to start the handshake again. Off unless the engine is built with it.
//!
//! There are no timers. The engine can only send in reply to a Ping, so the
//! times are compared when bytes and Pings arrive.

use std::time::Duration;

use tokio::time::Instant;
use tracing::{info, warn};

use crate::event::SessionState;
use crate::session::Session;

const SILENCE: &str = "no data from the CB";
const UNFINISHED: &str = "handshake or dump not finished";

/// Limits for [`crate::CbEngine::with_handshake_redo`].
#[derive(Debug, Clone, Copy)]
pub struct HandshakeRedo {
    /// If data arrives after this long with none, redo the handshake.
    pub silence: Duration,
    /// A handshake or dump still unfinished after this long starts again.
    pub unfinished: Duration,
    /// Shortest time between the starts of two redone handshakes.
    pub min_gap: Duration,
}

impl Default for HandshakeRedo {
    fn default() -> Self {
        Self {
            silence: Duration::from_secs(10),
            unfinished: Duration::from_secs(30),
            min_gap: Duration::from_secs(60),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Redo {
    limits: HandshakeRedo,
    last_rx: Option<Instant>,
    /// First Ping since the session was last in sync, or the last redo.
    waiting_since: Option<Instant>,
    last_start: Option<Instant>,
    /// Why a redo was asked for, until one starts.
    requested: Option<&'static str>,
    /// An unfinished handshake was logged and nothing has synced since.
    failing: bool,
    /// `Negotiating` was the last session state sent out.
    pub(crate) negotiating: bool,
}

impl Redo {
    pub(crate) const fn new(limits: HandshakeRedo) -> Self {
        Self {
            limits,
            last_rx: None,
            waiting_since: None,
            last_start: None,
            requested: None,
            failing: false,
            // The runner sends `Negotiating` before anything else.
            negotiating: true,
        }
    }

    /// Note that bytes arrived. Returns `true` if they ended a silence.
    pub(crate) fn on_bytes(&mut self) -> bool {
        let silent = self
            .last_rx
            .is_some_and(|at| at.elapsed() >= self.limits.silence);
        self.last_rx = Some(Instant::now());
        if silent {
            self.request(SILENCE);
        }
        silent
    }

    /// Ask for a redo. Requests made while one is waiting are merged into it.
    pub(crate) fn request(&mut self, reason: &'static str) {
        self.requested.get_or_insert(reason);
    }

    /// Call before the session answers a Ping. Returns `true` if the handshake
    /// has to start again with this Ping.
    pub(crate) fn on_ping(&mut self, session: &Session) -> bool {
        if session.is_unstarted() {
            // The startup handshake begins with this Ping, so there's nothing
            // to redo.
            self.requested = None;
        }
        let synced = session.is_synced();
        let late = !synced
            && self
                .waiting_since
                .is_some_and(|at| at.elapsed() >= self.limits.unfinished);
        if !synced {
            self.waiting_since.get_or_insert_with(Instant::now);
        }

        let Some(reason) = self.requested.or_else(|| late.then_some(UNFINISHED)) else {
            return false;
        };
        if self
            .last_start
            .is_some_and(|at| at.elapsed() < self.limits.min_gap)
        {
            return false;
        }
        self.requested = None;
        self.last_start = Some(Instant::now());
        self.waiting_since = self.last_start;

        // Only the first of a run of unfinished handshakes is logged.
        if reason != UNFINISHED {
            warn!(reason, "redoing the CB handshake");
        } else if !self.failing {
            self.failing = true;
            warn!(reason, "redoing the CB handshake");
        }
        true
    }

    /// Note a session state sent out by the runner.
    pub(crate) fn on_state(&mut self, state: SessionState) {
        self.negotiating = state == SessionState::Negotiating;
        if state == SessionState::Synced {
            self.waiting_since = None;
            if self.failing {
                self.failing = false;
                info!("CB handshake finished after redoing it");
            }
        }
    }
}
