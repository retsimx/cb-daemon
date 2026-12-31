//! Async CB engine runner over a [`Link`].

use aa_frame::{Frame, FrameScanner, ScanItem};
use aa_link::Link;
use tokio::sync::mpsc;
use tracing::{trace, warn};

use crate::event::{EngineCmd, EngineEvent, SessionState};
use crate::redo::{HandshakeRedo, Redo};
use crate::session::Session;
use crate::wire::is_ping;

/// Async engine that drives a [`Link`] through a sync [`Session`].
pub struct CbEngine<L: Link> {
    link: L,
    /// `None` unless [`CbEngine::with_handshake_redo`] was used.
    redo: Option<Redo>,
}

impl<L: Link> CbEngine<L> {
    /// Wrap an open link. Session state starts at Init.
    #[must_use]
    pub const fn new(link: L) -> Self {
        Self { link, redo: None }
    }

    /// Redo the handshake after silence, on [`EngineCmd::RedoHandshake`], and
    /// when a handshake or dump doesn't finish.
    #[must_use]
    pub const fn with_handshake_redo(mut self, limits: HandshakeRedo) -> Self {
        self.redo = Some(Redo::new(limits));
        self
    }

    /// Run until [`EngineCmd::Shutdown`], link EOF (`Ok(0)`), or a link I/O error.
    ///
    /// Half-duplex: transmits at most one framed payload per parsed Ping, and
    /// only as the reply to that Ping.
    pub async fn run(
        mut self,
        mut cmd_rx: mpsc::Receiver<EngineCmd>,
        ev_tx: mpsc::Sender<EngineEvent>,
    ) {
        let mut session = Session::new();
        let mut scanner = FrameScanner::new();
        let mut buf = [0u8; 1024];

        let _ = ev_tx
            .send(EngineEvent::SessionState(SessionState::Negotiating))
            .await;

        loop {
            if session.is_shutdown() {
                let _ = self.link.close().await;
                return;
            }

            tokio::select! {
                cmd = cmd_rx.recv() => {
                    if self.apply_recv_cmd(&mut session, cmd, &ev_tx).await {
                        let _ = self.link.close().await;
                        return;
                    }
                }
                result = self.link.read(&mut buf) => {
                    if self
                        .on_link_read(&mut session, &mut scanner, &mut cmd_rx, &ev_tx, result, &buf)
                        .await
                    {
                        return;
                    }
                }
            }
        }
    }

    /// Apply a command from `recv`. Returns `true` when the runner should exit.
    async fn apply_recv_cmd(
        &mut self,
        session: &mut Session,
        cmd: Option<EngineCmd>,
        ev_tx: &mpsc::Sender<EngineEvent>,
    ) -> bool {
        let Some(cmd) = cmd else {
            return true;
        };
        self.apply_cmd(session, cmd, ev_tx).await;
        session.is_shutdown()
    }

    async fn apply_cmd(
        &mut self,
        session: &mut Session,
        cmd: EngineCmd,
        ev_tx: &mpsc::Sender<EngineEvent>,
    ) {
        match cmd {
            EngineCmd::ResyncMailbox => self.send_state(SessionState::Resyncing, ev_tx).await,
            EngineCmd::RedoHandshake => {
                if let Some(redo) = &mut self.redo {
                    redo.request("requested by the daemon");
                } else {
                    warn!("handshake redo is off; ignoring RedoHandshake");
                }
            }
            _ => {}
        }
        session.apply_cmd(cmd);
    }

    async fn send_state(&mut self, state: SessionState, ev_tx: &mpsc::Sender<EngineEvent>) {
        if let Some(redo) = &mut self.redo {
            redo.on_state(state);
        }
        let _ = ev_tx.send(EngineEvent::SessionState(state)).await;
    }

    /// Start the handshake again if it's due, before a Ping is answered.
    async fn redo_if_due(&mut self, session: &mut Session, ev_tx: &mpsc::Sender<EngineEvent>) {
        let Some(redo) = &mut self.redo else {
            return;
        };
        if !redo.on_ping(session) {
            return;
        }
        session.redo_handshake();
        if !redo.negotiating {
            self.send_state(SessionState::Negotiating, ev_tx).await;
        }
    }

    /// Handle one `link.read` result. Returns `true` when the runner should exit.
    async fn on_link_read(
        &mut self,
        session: &mut Session,
        scanner: &mut FrameScanner,
        cmd_rx: &mut mpsc::Receiver<EngineCmd>,
        ev_tx: &mpsc::Sender<EngineEvent>,
        result: std::io::Result<usize>,
        buf: &[u8],
    ) -> bool {
        let n = match result {
            Ok(0) => {
                let _ = ev_tx
                    .send(EngineEvent::SessionState(SessionState::LinkDown))
                    .await;
                let _ = ev_tx
                    .send(EngineEvent::LinkError(
                        "link EOF (read returned 0); accessory closed or detached".into(),
                    ))
                    .await;
                let _ = self.link.close().await;
                return true;
            }
            Ok(n) => n,
            Err(err) => {
                let _ = ev_tx
                    .send(EngineEvent::SessionState(SessionState::LinkDown))
                    .await;
                let _ = ev_tx.send(EngineEvent::LinkError(err.to_string())).await;
                let _ = self.link.close().await;
                return true;
            }
        };

        if self.redo.as_mut().is_some_and(Redo::on_bytes) {
            // A frame cut off by the silence would run into the next one.
            *scanner = FrameScanner::new();
        }

        let out = match scanner.push(&buf[..n]) {
            Err(err) => {
                let _ = ev_tx
                    .send(EngineEvent::ProtocolWarn(format!("frame scan: {err:?}")))
                    .await;
                return false;
            }
            Ok(out) => out,
        };

        for item in out.items {
            match item {
                ScanItem::Frame(frame) => {
                    if self.dispatch_frame(session, cmd_rx, ev_tx, frame).await {
                        return true;
                    }
                }
                ScanItem::CrcFailure(failure) => {
                    // Mirror aaservice per-frame polarity (f4170w/f4169v):
                    // a CRC-failed getCAN arms ackCAN 0 on the next ping so the
                    // CB retries the records.
                    session.on_crc_failure(failure.payload.starts_with(b"getCAN"));
                    let _ = ev_tx
                        .send(EngineEvent::ProtocolWarn(format!(
                            "frame CRC failed (expected {:#04x}, got {:#04x}): {}",
                            failure.expected,
                            failure.actual,
                            String::from_utf8_lossy(&failure.payload)
                        )))
                        .await;
                }
            }
        }
        false
    }

    /// Process one parsed frame (drain cmds, Ping TX or event fan-out).
    /// Returns `true` when the runner should exit.
    async fn dispatch_frame(
        &mut self,
        session: &mut Session,
        cmd_rx: &mut mpsc::Receiver<EngineCmd>,
        ev_tx: &mpsc::Sender<EngineEvent>,
        frame: Frame,
    ) -> bool {
        while let Ok(cmd) = cmd_rx.try_recv() {
            self.apply_cmd(session, cmd, ev_tx).await;
        }
        if session.is_shutdown() {
            let _ = self.link.close().await;
            return true;
        }

        if is_ping(&frame.payload) {
            self.redo_if_due(session, ev_tx).await;
            if let Some(payload) = session.on_ping() {
                let msg_ids = session.take_write_flushed();
                let encoded = Frame { payload }.encode();
                trace!(frame = %String::from_utf8_lossy(&encoded), "engine TX");
                if let Err(err) = self.link.write_all(&encoded).await {
                    let _ = ev_tx
                        .send(EngineEvent::SessionState(SessionState::LinkDown))
                        .await;
                    let _ = ev_tx.send(EngineEvent::LinkError(err.to_string())).await;
                    let _ = self.link.close().await;
                    return true;
                }
                if !msg_ids.is_empty()
                    && ev_tx
                        .send(EngineEvent::WriteFlushed(msg_ids))
                        .await
                        .is_err()
                {
                    warn!("engine event channel closed; engine exiting");
                    let _ = self.link.close().await;
                    return true;
                }
            }
            return false;
        }

        trace!(frame = %String::from_utf8_lossy(&frame.payload), "engine RX");

        for event in session.on_frame(&frame.payload) {
            let is_snapshot = matches!(event, EngineEvent::Snapshot { .. });
            if ev_tx.send(event).await.is_err() {
                warn!("engine event channel closed; engine exiting");
                let _ = self.link.close().await;
                return true;
            }
            if is_snapshot {
                self.send_state(SessionState::Synced, ev_tx).await;
            }
        }
        false
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use aa_frame::Frame;
    use aa_link::{Link, MockLink};
    use aa_registers::{CanRecord, Dest, RegId, UnitId, UnitType};
    use tokio::sync::{Mutex, Notify, mpsc};
    use tokio::time::{Duration, timeout};

    use super::CbEngine;
    use crate::event::{EngineCmd, EngineEvent, SessionState};
    use crate::redo::HandshakeRedo;
    use crate::wire::{
        ACK_CAN, ACK_CAN_ZERO, DIRTY_RESET_SET_CAN, DUMP_SET_CAN, EMPTY_SET_CAN, GET_SYSTEM_DATA,
    };

    /// [`MockLink`] shared with tests; `read` waits when inbound is empty (not EOF).
    struct SharedMockLink {
        inner: Arc<Mutex<MockLink>>,
        notify: Arc<Notify>,
    }

    impl SharedMockLink {
        fn new() -> (Self, Arc<Mutex<MockLink>>, Arc<Notify>) {
            let inner = Arc::new(Mutex::new(MockLink::new()));
            let notify = Arc::new(Notify::new());
            (
                Self {
                    inner: Arc::clone(&inner),
                    notify: Arc::clone(&notify),
                },
                inner,
                notify,
            )
        }
    }

    impl Link for SharedMockLink {
        async fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            loop {
                let n = {
                    let mut guard = self.inner.lock().await;
                    let n = guard.read(buf).await?;
                    drop(guard);
                    n
                };
                if n > 0 {
                    return Ok(n);
                }
                self.notify.notified().await;
            }
        }

        async fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
            let mut guard = self.inner.lock().await;
            guard.write_all(data).await
        }

        async fn close(&mut self) -> std::io::Result<()> {
            let result = {
                let mut guard = self.inner.lock().await;
                let result = guard.close().await;
                drop(guard);
                result
            };
            self.notify.notify_waiters();
            result
        }
    }

    async fn push_frame(mock: &Arc<Mutex<MockLink>>, notify: &Notify, payload: &[u8]) {
        let bytes = Frame {
            payload: payload.to_vec(),
        }
        .encode();
        let mut g = mock.lock().await;
        g.push_inbound(&bytes);
        drop(g);
        notify.notify_one();
    }

    fn sample_record() -> CanRecord {
        CanRecord {
            unit_type: UnitType::new(0x07),
            dest: Dest::Tablet,
            unit_id: UnitId::try_new(0x0_ABCDE).unwrap(),
            reg: RegId::new(0x05),
            data: [0x01, 0x01, 0x03, 0x30, 0x00, 0x01, 0x00],
        }
    }

    async fn wait_written_contains(mock: &Arc<Mutex<MockLink>>, needle: &[u8]) {
        timeout(Duration::from_secs(2), async {
            loop {
                {
                    let guard = mock.lock().await;
                    if guard.written().windows(needle.len()).any(|w| w == needle) {
                        return;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("timeout waiting for written bytes");
    }

    #[allow(clippy::future_not_send)] // test helper; closure is not stored across tasks
    async fn recv_event(
        ev_rx: &mut mpsc::Receiver<EngineEvent>,
        pred: impl Fn(&EngineEvent) -> bool,
    ) -> EngineEvent {
        timeout(Duration::from_secs(2), async {
            loop {
                let ev = ev_rx.recv().await.expect("event");
                if pred(&ev) {
                    return ev;
                }
            }
        })
        .await
        .expect("timeout waiting for event")
    }

    fn encoded(payload: &[u8]) -> Vec<u8> {
        Frame {
            payload: payload.to_vec(),
        }
        .encode()
    }

    async fn negotiate_through_can2(mock: &Arc<Mutex<MockLink>>, notify: &Notify) {
        push_frame(mock, notify, b"Ping").await;
        wait_written_contains(mock, &encoded(GET_SYSTEM_DATA)).await;
        push_frame(mock, notify, b"CAN2 in use").await;
    }

    fn get_can_body(records: &[CanRecord]) -> Vec<u8> {
        let mut body = b"getCAN 1 ".to_vec();
        for rec in records {
            body.extend_from_slice(rec.to_wire().as_bytes());
            body.push(b' ');
        }
        body.pop();
        body
    }

    /// Two-phase dump: dirty reset → reset getCAN → ack → 08-flush dump.
    async fn dump_via_two_phase(mock: &Arc<Mutex<MockLink>>, notify: &Notify) {
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(mock, notify, b"Ping").await;
        wait_written_contains(mock, &encoded(DIRTY_RESET_SET_CAN)).await;
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        let reset_rec = CanRecord {
            unit_type: UnitType::new(0x07),
            dest: Dest::Tablet,
            unit_id: UnitId::try_new(0x0_ABCDE).unwrap(),
            reg: RegId::new(0x06),
            data: [0; 7],
        };
        push_frame(mock, notify, &get_can_body(&[reset_rec])).await;
        push_frame(mock, notify, b"Ping").await;
        wait_written_contains(mock, &encoded(ACK_CAN)).await;
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(mock, notify, b"Ping").await;
        wait_written_contains(mock, &encoded(DUMP_SET_CAN)).await;
    }

    // Single end-to-end acceptance scenario (negotiate→dump→poll→write→ack);
    // kept as one test despite length >50 for readability of the path.
    #[tokio::test]
    async fn mocklink_full_path_negotiate_dump_poll_write_ack() {
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        negotiate_through_can2(&mock, &notify).await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Negotiated { .. })).await;

        dump_via_two_phase(&mock, &notify).await;

        {
            let rec = sample_record();
            let mut body = b"getCAN 1 ".to_vec();
            body.extend_from_slice(rec.to_wire().as_bytes());
            push_frame(&mock, &notify, &body).await;
        }
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(ACK_CAN)).await;

        // The reset-response getCAN announced reg 06, so JZ18 precedes the poll.
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        let jz18 =
            crate::wire::build_jz18(UnitType::new(0x07), UnitId::try_new(0x0_ABCDE).unwrap());
        let expected_jz18 = encoded(&crate::wire::build_set_can(std::slice::from_ref(&jz18)));
        wait_written_contains(&mock, &expected_jz18).await;

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(EMPTY_SET_CAN)).await;

        let write_rec = CanRecord {
            unit_type: UnitType::new(0x07),
            dest: Dest::ControlBox,
            unit_id: UnitId::try_new(0).unwrap(),
            reg: RegId::new(0x06),
            data: [0; 7],
        };
        cmd_tx
            .send(EngineCmd::WriteRegisters(vec![(write_rec.clone(), None)]))
            .await
            .unwrap();

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        let expected_set = encoded(&crate::wire::build_set_can(std::slice::from_ref(
            &write_rec,
        )));
        wait_written_contains(&mock, &expected_set).await;

        {
            let mut body = b"getCAN 1 ".to_vec();
            body.extend_from_slice(sample_record().to_wire().as_bytes());
            push_frame(&mock, &notify, &body).await;
        }
        let _ = recv_event(&mut ev_rx, |e| {
            matches!(e, EngineEvent::RegistersChanged { .. })
        })
        .await;

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(ACK_CAN)).await;

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    /// Drive the engine through negotiate → two-phase dump → Snapshot, then
    /// settle steady TX (ack → JZ18 → empty poll) so the write queue is idle.
    async fn drive_to_idle_steady(
        mock: &Arc<Mutex<MockLink>>,
        notify: &Notify,
        ev_rx: &mut mpsc::Receiver<EngineEvent>,
    ) {
        negotiate_through_can2(mock, notify).await;
        let _ = recv_event(ev_rx, |e| matches!(e, EngineEvent::Negotiated { .. })).await;

        dump_via_two_phase(mock, notify).await;
        let rec = sample_record();
        push_frame(mock, notify, &get_can_body(std::slice::from_ref(&rec))).await;
        let _ = recv_event(ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;
        let _ = recv_event(ev_rx, |e| {
            matches!(e, EngineEvent::SessionState(SessionState::Synced))
        })
        .await;

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(mock, notify, b"Ping").await;
        wait_written_contains(mock, &encoded(ACK_CAN)).await;

        // The reset-response getCAN announced reg 06, so JZ18 precedes the poll.
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(mock, notify, b"Ping").await;
        let jz18 =
            crate::wire::build_jz18(UnitType::new(0x07), UnitId::try_new(0x0_ABCDE).unwrap());
        let expected_jz18 = encoded(&crate::wire::build_set_can(std::slice::from_ref(&jz18)));
        wait_written_contains(mock, &expected_jz18).await;

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(mock, notify, b"Ping").await;
        wait_written_contains(mock, &encoded(EMPTY_SET_CAN)).await;
    }

    fn write_record() -> CanRecord {
        CanRecord {
            unit_type: UnitType::new(0x07),
            dest: Dest::ControlBox,
            unit_id: UnitId::try_new(0).unwrap(),
            reg: RegId::new(0x06),
            data: [0; 7],
        }
    }

    #[tokio::test]
    async fn write_flushed_carries_exactly_the_drained_msg_ids() {
        // D-17: the flush event must carry exactly the msg_ids drained into the
        // just-TX'd frame, in queue order.
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        drive_to_idle_steady(&mock, &notify, &mut ev_rx).await;

        cmd_tx
            .send(EngineCmd::WriteRegisters(vec![
                (write_record(), Some("a".into())),
                (write_record(), Some("b".into())),
            ]))
            .await
            .unwrap();

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        let expected_set = encoded(&crate::wire::build_set_can(&[
            write_record(),
            write_record(),
        ]));
        wait_written_contains(&mock, &expected_set).await;

        let ev = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::WriteFlushed(_))).await;
        match ev {
            EngineEvent::WriteFlushed(ids) => {
                assert_eq!(
                    ids,
                    vec!["a".to_string(), "b".to_string()],
                    "flush must carry both drained msg_ids in order"
                );
            }
            other => panic!("expected WriteFlushed, got {other:?}"),
        }

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn write_queued_after_drain_flushes_in_the_next_frame() {
        // D-17: a write that lands between the per-frame drain and the flush
        // broadcast must not be acked by the current flush; it rides the next.
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        drive_to_idle_steady(&mock, &notify, &mut ev_rx).await;

        // First write, first frame: flush_1 = ["first"].
        cmd_tx
            .send(EngineCmd::WriteRegisters(vec![(
                write_record(),
                Some("first".into()),
            )]))
            .await
            .unwrap();
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        let expected_set = encoded(&crate::wire::build_set_can(std::slice::from_ref(
            &write_record(),
        )));
        wait_written_contains(&mock, &expected_set).await;
        let ev1 = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::WriteFlushed(_))).await;
        match ev1 {
            EngineEvent::WriteFlushed(ids) => {
                assert_eq!(ids, vec!["first".to_string()]);
            }
            other => panic!("expected WriteFlushed, got {other:?}"),
        }

        // Second write, second frame: flush_2 = ["second"], not a mix.
        cmd_tx
            .send(EngineCmd::WriteRegisters(vec![(
                write_record(),
                Some("second".into()),
            )]))
            .await
            .unwrap();
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &expected_set).await;
        let ev2 = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::WriteFlushed(_))).await;
        match ev2 {
            EngineEvent::WriteFlushed(ids) => {
                assert_eq!(
                    ids,
                    vec!["second".to_string()],
                    "late write must flush in the next frame only"
                );
            }
            other => panic!("expected WriteFlushed, got {other:?}"),
        }

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn internal_none_writes_emit_no_flush_event() {
        // D-17: internal writes (None msg_id) never produce a flush event with
        // phantom ids; the machinery still flushes a later client write.
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        drive_to_idle_steady(&mock, &notify, &mut ev_rx).await;

        cmd_tx
            .send(EngineCmd::WriteRegisters(vec![(write_record(), None)]))
            .await
            .unwrap();
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        let expected_set = encoded(&crate::wire::build_set_can(std::slice::from_ref(
            &write_record(),
        )));
        wait_written_contains(&mock, &expected_set).await;

        // Nothing may arrive: no flush event for a None-id write.
        assert!(
            timeout(Duration::from_millis(200), ev_rx.recv())
                .await
                .is_err(),
            "None-id writes must not emit a WriteFlushed event"
        );

        // A subsequent client write still flushes — the machinery is alive.
        cmd_tx
            .send(EngineCmd::WriteRegisters(vec![(
                write_record(),
                Some("x".into()),
            )]))
            .await
            .unwrap();
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &expected_set).await;
        let ev = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::WriteFlushed(_))).await;
        match ev {
            EngineEvent::WriteFlushed(ids) => assert_eq!(ids, vec!["x".to_string()]),
            other => panic!("expected WriteFlushed, got {other:?}"),
        }

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn mocklink_mixed_burst_crc_failure_dispatches_good_frame_and_nacks() {
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        negotiate_through_can2(&mock, &notify).await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Negotiated { .. })).await;

        dump_via_two_phase(&mock, &notify).await;

        // Reach Steady: the first getCAN after the dump emits Snapshot. It
        // carries the reg-05 sample so no unit flush is queued on top of the
        // pending JZ18 (the flush would bundle both into one combined setCAN).
        push_frame(
            &mock,
            &notify,
            &get_can_body(std::slice::from_ref(&sample_record())),
        )
        .await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;

        // Drain the ack + JZ18 pings so the wire is quiet before the burst.
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(ACK_CAN)).await;
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        let jz18 =
            crate::wire::build_jz18(UnitType::new(0x07), UnitId::try_new(0x0_ABCDE).unwrap());
        let expected_jz18 = encoded(&crate::wire::build_set_can(std::slice::from_ref(&jz18)));
        wait_written_contains(&mock, &expected_jz18).await;

        // One inbound chunk carrying [good getCAN, CRC-corrupted getCAN] so a
        // single scanner push yields both items in wire order. The corrupted
        // frame flips the last payload byte (the `getCAN` prefix stays intact
        // so the arming check fires); decode yields InvalidCrc, never Malformed.
        let good = get_can_body(std::slice::from_ref(&sample_record()));
        let mut bad = encoded(&good);
        let last_payload = bad.len() - 8;
        bad[last_payload] ^= 0x01;
        let mut burst = encoded(&good);
        burst.extend_from_slice(&bad);
        {
            let mut g = mock.lock().await;
            g.push_inbound(&burst);
            drop(g);
            notify.notify_one();
        }

        // The good frame still dispatches (Steady → RegistersChanged)...
        let _ = recv_event(&mut ev_rx, |e| {
            matches!(e, EngineEvent::RegistersChanged { .. })
        })
        .await;
        // ...and the CRC failure is surfaced as a ProtocolWarn.
        let warn = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::ProtocolWarn(_))).await;
        match warn {
            EngineEvent::ProtocolWarn(msg) => assert!(msg.contains("CRC"), "warn: {msg}"),
            other => panic!("expected ProtocolWarn, got {other:?}"),
        }

        // Next ping carries ackCAN 0 (last frame's CRC was bad).
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(ACK_CAN_ZERO)).await;

        // A retransmitted good getCAN is acked with ackCAN 1 (no polarity leak).
        push_frame(&mock, &notify, &good).await;
        let _ = recv_event(&mut ev_rx, |e| {
            matches!(e, EngineEvent::RegistersChanged { .. })
        })
        .await;
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(ACK_CAN)).await;

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn mocklink_read_register_resolves_on_flush_get_can() {
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        negotiate_through_can2(&mock, &notify).await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Negotiated { .. })).await;

        dump_via_two_phase(&mock, &notify).await;
        let rec = sample_record();
        push_frame(&mock, &notify, &get_can_body(std::slice::from_ref(&rec))).await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(ACK_CAN)).await;

        // The reset-response getCAN announced reg 06, so JZ18 precedes the poll.
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        let jz18 =
            crate::wire::build_jz18(UnitType::new(0x07), UnitId::try_new(0x0_ABCDE).unwrap());
        let expected_jz18 = encoded(&crate::wire::build_set_can(std::slice::from_ref(&jz18)));
        wait_written_contains(&mock, &expected_jz18).await;

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(EMPTY_SET_CAN)).await;

        // Queue a read of reg 05 on the announced unit.
        cmd_tx
            .send(EngineCmd::ReadRegister {
                unit_type: UnitType::new(0x07),
                unit_id: UnitId::try_new(0x0_ABCDE).unwrap(),
                reg: RegId::new(0x05),
                zone: None,
            })
            .await
            .unwrap();

        // Next ping TXs the unit-scoped reg-06 flush (same record shape as the
        // write-path test's flush).
        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        let flush = CanRecord {
            unit_type: UnitType::new(0x07),
            dest: Dest::ControlBox,
            unit_id: UnitId::try_new(0x0_ABCDE).unwrap(),
            reg: RegId::new(0x06),
            data: [0; 7],
        };
        let expected_flush = encoded(&crate::wire::build_set_can(std::slice::from_ref(&flush)));
        wait_written_contains(&mock, &expected_flush).await;

        // The flush's getCAN carries a fresh reg-05 payload → RegisterRead.
        let mut fresh = rec.clone();
        fresh.data = [0x02, 0x02, 0x04, 0x31, 0x00, 0x02, 0x00];
        push_frame(&mock, &notify, &get_can_body(&[fresh.clone()])).await;
        let read = recv_event(&mut ev_rx, |e| {
            matches!(e, EngineEvent::RegisterRead { .. })
        })
        .await;
        match read {
            EngineEvent::RegisterRead {
                unit_type,
                unit_id,
                reg,
                zone,
                data: Some(data),
            } => {
                assert_eq!(unit_type, fresh.unit_type);
                assert_eq!(unit_id, fresh.unit_id);
                assert_eq!(reg, fresh.reg);
                assert_eq!(zone, None);
                assert_eq!(data, fresh.data);
            }
            other => panic!("expected resolved RegisterRead, got {other:?}"),
        }

        {
            let mut g = mock.lock().await;
            let _ = g.take_written();
        }
        push_frame(&mock, &notify, b"Ping").await;
        wait_written_contains(&mock, &encoded(ACK_CAN)).await;

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn mocklink_resync_emits_fresh_snapshot() {
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        negotiate_through_can2(&mock, &notify).await;
        dump_via_two_phase(&mock, &notify).await;
        push_frame(&mock, &notify, b"getCAN 1").await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;

        cmd_tx.send(EngineCmd::ResyncMailbox).await.unwrap();
        dump_via_two_phase(&mock, &notify).await;
        push_frame(&mock, &notify, b"getCAN 1 0703abcde0501010330000100").await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn link_error_emits_and_exits() {
        let mut link = MockLink::new();
        link.close().await.unwrap();

        let (_cmd_tx, cmd_rx) = mpsc::channel::<EngineCmd>(1);
        let (ev_tx, mut ev_rx) = mpsc::channel(4);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        let ev = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::LinkError(_))).await;
        assert!(matches!(ev, EngineEvent::LinkError(_)));

        timeout(Duration::from_secs(2), join)
            .await
            .expect("join")
            .expect("task");
    }

    #[tokio::test]
    async fn link_eof_zero_read_emits_link_error_and_exits() {
        // Regression: accessory detach returned Ok(0) and the engine exited silently.
        let link = MockLink::new(); // empty inbound → read returns Ok(0)

        let (_cmd_tx, cmd_rx) = mpsc::channel::<EngineCmd>(1);
        let (ev_tx, mut ev_rx) = mpsc::channel(4);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        let ev = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::LinkError(_))).await;
        match ev {
            EngineEvent::LinkError(msg) => {
                assert!(
                    msg.contains("EOF") || msg.contains('0'),
                    "expected EOF wording, got {msg}"
                );
            }
            other => panic!("expected LinkError, got {other:?}"),
        }

        timeout(Duration::from_secs(2), join)
            .await
            .expect("join")
            .expect("task");
    }

    #[tokio::test]
    async fn session_state_first_event_is_negotiating() {
        let (link, _mock, _notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        let first = timeout(Duration::from_secs(2), ev_rx.recv())
            .await
            .expect("timeout waiting for first event")
            .expect("event channel closed");
        assert!(
            matches!(first, EngineEvent::SessionState(SessionState::Negotiating)),
            "first event should be SessionState(Negotiating), got {first:?}"
        );

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn session_state_synced_accompanies_snapshot() {
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        negotiate_through_can2(&mock, &notify).await;
        dump_via_two_phase(&mock, &notify).await;
        push_frame(&mock, &notify, b"getCAN 1").await;
        let snap = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;
        assert!(matches!(snap, EngineEvent::Snapshot { .. }));
        let next = timeout(Duration::from_secs(2), ev_rx.recv())
            .await
            .expect("timeout waiting for Synced after Snapshot")
            .expect("event channel closed");
        assert!(
            matches!(next, EngineEvent::SessionState(SessionState::Synced)),
            "expected SessionState(Synced) right after Snapshot, got {next:?}"
        );

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn session_state_resync_emits_resyncing_before_synced_snapshot() {
        let (link, mock, notify) = SharedMockLink::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (ev_tx, mut ev_rx) = mpsc::channel(16);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        negotiate_through_can2(&mock, &notify).await;
        dump_via_two_phase(&mock, &notify).await;
        push_frame(&mock, &notify, b"getCAN 1").await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;
        let _ = recv_event(&mut ev_rx, |e| {
            matches!(e, EngineEvent::SessionState(SessionState::Synced))
        })
        .await;

        cmd_tx.send(EngineCmd::ResyncMailbox).await.unwrap();
        let resyncing = recv_event(&mut ev_rx, |e| {
            matches!(e, EngineEvent::SessionState(SessionState::Resyncing))
        })
        .await;
        assert!(matches!(
            resyncing,
            EngineEvent::SessionState(SessionState::Resyncing)
        ));

        dump_via_two_phase(&mock, &notify).await;
        push_frame(&mock, &notify, b"getCAN 1").await;
        let _ = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::Snapshot { .. })).await;
        let synced = recv_event(&mut ev_rx, |e| {
            matches!(e, EngineEvent::SessionState(SessionState::Synced))
        })
        .await;
        assert!(matches!(
            synced,
            EngineEvent::SessionState(SessionState::Synced)
        ));

        cmd_tx.send(EngineCmd::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), join)
            .await
            .expect("engine join timeout")
            .expect("engine task");
    }

    #[tokio::test]
    async fn session_state_link_down_before_link_error() {
        let mut link = MockLink::new();
        link.close().await.unwrap();

        let (_cmd_tx, cmd_rx) = mpsc::channel::<EngineCmd>(1);
        let (ev_tx, mut ev_rx) = mpsc::channel(4);

        let engine = CbEngine::new(link);
        let join = tokio::spawn(async move {
            engine.run(cmd_rx, ev_tx).await;
        });

        let state = recv_event(&mut ev_rx, |e| {
            matches!(e, EngineEvent::SessionState(SessionState::LinkDown))
        })
        .await;
        assert!(matches!(
            state,
            EngineEvent::SessionState(SessionState::LinkDown)
        ));
        let err = recv_event(&mut ev_rx, |e| matches!(e, EngineEvent::LinkError(_))).await;
        assert!(matches!(err, EngineEvent::LinkError(_)));

        timeout(Duration::from_secs(2), join)
            .await
            .expect("join")
            .expect("task");
    }

    /// A limit no test reaches.
    const NEVER: Duration = Duration::from_secs(600);

    fn limits(silence: u64, unfinished: u64, min_gap: u64) -> HandshakeRedo {
        let ms = |v: u64| {
            if v == 0 {
                NEVER
            } else {
                Duration::from_millis(v)
            }
        };
        HandshakeRedo {
            silence: ms(silence),
            unfinished: ms(unfinished),
            min_gap: ms(min_gap),
        }
    }

    /// No shortest time between redos, for tests that aren't about it.
    const NO_GAP: u64 = 1;

    struct Rig {
        mock: Arc<Mutex<MockLink>>,
        notify: Arc<Notify>,
        cmd_tx: mpsc::Sender<EngineCmd>,
        ev_rx: mpsc::Receiver<EngineEvent>,
        join: tokio::task::JoinHandle<()>,
    }

    impl Rig {
        fn start(redo: Option<HandshakeRedo>) -> Self {
            let (link, mock, notify) = SharedMockLink::new();
            let (cmd_tx, cmd_rx) = mpsc::channel(8);
            let (ev_tx, ev_rx) = mpsc::channel(64);
            let mut engine = CbEngine::new(link);
            if let Some(limits) = redo {
                engine = engine.with_handshake_redo(limits);
            }
            let join = tokio::spawn(engine.run(cmd_rx, ev_tx));
            Self {
                mock,
                notify,
                cmd_tx,
                ev_rx,
                join,
            }
        }

        async fn push(&self, payload: &[u8]) {
            push_frame(&self.mock, &self.notify, payload).await;
        }

        async fn push_raw(&self, bytes: &[u8]) {
            self.mock.lock().await.push_inbound(bytes);
            self.notify.notify_one();
        }

        async fn send(&self, cmd: EngineCmd) {
            self.cmd_tx.send(cmd).await.unwrap();
        }

        /// Ping, and check that exactly `payload` comes back.
        async fn ping(&self, payload: &[u8]) {
            let _ = self.mock.lock().await.take_written();
            self.push(b"Ping").await;
            let want = encoded(payload);
            wait_written_contains(&self.mock, &want).await;
            assert_eq!(
                String::from_utf8_lossy(self.mock.lock().await.written()),
                String::from_utf8_lossy(&want)
            );
        }

        /// Ping, and check that nothing comes back.
        async fn quiet_ping(&self) {
            let _ = self.mock.lock().await.take_written();
            self.push(b"Ping").await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(self.mock.lock().await.written().is_empty());
        }

        /// From `getSystemData` to the dump request.
        async fn to_dump(&self) {
            self.ping(GET_SYSTEM_DATA).await;
            self.push(b"CAN2 in use").await;
            self.reset_and_dump().await;
        }

        async fn reset_and_dump(&self) {
            self.ping(DIRTY_RESET_SET_CAN).await;
            let mut reset_rec = sample_record();
            reset_rec.reg = RegId::new(0x06);
            reset_rec.data = [0; 7];
            self.push(&get_can_body(&[reset_rec])).await;
            self.ping(ACK_CAN).await;
            self.ping(DUMP_SET_CAN).await;
        }

        async fn finish_dump(&mut self) {
            self.push(&get_can_body(&[sample_record()])).await;
            let _ = recv_event(&mut self.ev_rx, |e| {
                matches!(e, EngineEvent::SessionState(SessionState::Synced))
            })
            .await;
        }

        /// Ack, JZ18 reply, then the empty poll.
        async fn settle(&self) {
            self.ping(ACK_CAN).await;
            let jz18 = crate::wire::build_jz18(UnitType::AIRCON, sample_record().unit_id);
            self.ping(&crate::wire::build_set_can(&[jz18])).await;
            self.ping(EMPTY_SET_CAN).await;
        }

        async fn sync(&mut self) {
            self.to_dump().await;
            self.finish_dump().await;
            self.settle().await;
        }

        /// Events waiting now.
        fn events(&mut self) -> Vec<EngineEvent> {
            std::iter::from_fn(|| self.ev_rx.try_recv().ok()).collect()
        }

        fn states(&mut self) -> Vec<SessionState> {
            self.events()
                .into_iter()
                .filter_map(|e| match e {
                    EngineEvent::SessionState(state) => Some(state),
                    _ => None,
                })
                .collect()
        }

        async fn stop(self) {
            self.send(EngineCmd::Shutdown).await;
            timeout(Duration::from_secs(2), self.join)
                .await
                .expect("engine join timeout")
                .expect("engine task");
        }
    }

    async fn pause(ms: u64) {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    #[tokio::test]
    async fn redo_off_ignores_silence_command_and_unanswered_resync() {
        let mut rig = Rig::start(None);
        rig.sync().await;
        let _ = rig.events();

        pause(400).await;
        rig.send(EngineCmd::RedoHandshake).await;
        rig.ping(EMPTY_SET_CAN).await;
        assert!(rig.events().is_empty());

        rig.send(EngineCmd::ResyncMailbox).await;
        rig.ping(DIRTY_RESET_SET_CAN).await;
        rig.ping(DUMP_SET_CAN).await;
        pause(400).await;
        rig.quiet_ping().await;
        assert_eq!(rig.states(), [SessionState::Resyncing]);
        rig.stop().await;
    }

    #[tokio::test]
    async fn silence_then_data_redoes_the_handshake() {
        let mut rig = Rig::start(Some(limits(300, 0, NO_GAP)));
        rig.sync().await;
        let _ = rig.events();

        pause(450).await;
        rig.ping(GET_SYSTEM_DATA).await;
        assert_eq!(rig.states(), [SessionState::Negotiating]);
        rig.push(b"CAN2 in use").await;
        rig.reset_and_dump().await;
        rig.finish_dump().await;
        rig.settle().await;
        rig.stop().await;
    }

    #[tokio::test]
    async fn short_gap_does_not_redo() {
        let mut rig = Rig::start(Some(limits(5000, 0, NO_GAP)));
        rig.sync().await;
        let _ = rig.events();

        pause(100).await;
        rig.ping(EMPTY_SET_CAN).await;
        assert!(rig.events().is_empty());
        rig.stop().await;
    }

    #[tokio::test]
    async fn partial_frame_from_before_the_silence_is_dropped() {
        let mut rig = Rig::start(Some(limits(300, 0, NO_GAP)));
        rig.sync().await;
        let _ = rig.events();

        rig.push_raw(b"<U>getCAN 1 0703abcde05").await;
        pause(450).await;
        rig.ping(GET_SYSTEM_DATA).await;
        let events = rig.events();
        assert!(
            matches!(
                events.as_slice(),
                [EngineEvent::SessionState(SessionState::Negotiating)]
            ),
            "no CRC warning from the old half frame: {events:?}"
        );
        rig.stop().await;
    }

    #[tokio::test]
    async fn redo_command_redoes_the_handshake_even_with_can2_in_use() {
        // The long gap also shows the startup handshake doesn't count.
        let mut rig = Rig::start(Some(limits(0, 0, 0)));
        rig.sync().await;
        let _ = rig.events();

        rig.push(b"CAN2 in use").await;
        rig.send(EngineCmd::RedoHandshake).await;
        rig.ping(GET_SYSTEM_DATA).await;
        assert_eq!(rig.states(), [SessionState::Negotiating]);
        rig.push(b"CAN2 in use").await;
        rig.reset_and_dump().await;
        rig.finish_dump().await;
        rig.settle().await;
        rig.stop().await;
    }

    #[tokio::test]
    async fn redos_are_delayed_by_the_gap_and_merged() {
        let mut rig = Rig::start(Some(limits(0, 0, 700)));
        rig.sync().await;
        rig.send(EngineCmd::RedoHandshake).await;
        rig.sync().await;
        let _ = rig.events();

        rig.send(EngineCmd::RedoHandshake).await;
        rig.send(EngineCmd::RedoHandshake).await;
        rig.ping(EMPTY_SET_CAN).await;
        assert!(rig.events().is_empty());

        pause(800).await;
        rig.sync().await;
        pause(800).await;
        rig.ping(EMPTY_SET_CAN).await;
        rig.stop().await;
    }

    #[tokio::test]
    async fn unfinished_startup_dump_is_redone_until_it_finishes() {
        let mut rig = Rig::start(Some(limits(0, 300, 600)));
        rig.to_dump().await;
        rig.quiet_ping().await;
        let _ = rig.events();

        pause(400).await;
        rig.to_dump().await;
        // Late again, but too soon after the last redo.
        pause(400).await;
        rig.quiet_ping().await;
        pause(300).await;
        rig.to_dump().await;
        assert!(
            rig.states().is_empty(),
            "Negotiating was already the last state sent"
        );
        rig.finish_dump().await;
        // Only one JZ18, not one for each try.
        rig.settle().await;
        rig.stop().await;
    }

    #[tokio::test]
    async fn unanswered_client_resync_is_redone() {
        let mut rig = Rig::start(Some(limits(0, 500, NO_GAP)));
        rig.sync().await;
        let _ = rig.events();

        rig.send(EngineCmd::ResyncMailbox).await;
        rig.ping(DIRTY_RESET_SET_CAN).await;
        pause(300).await;
        // Asking again doesn't restart the clock.
        rig.send(EngineCmd::ResyncMailbox).await;
        rig.ping(DIRTY_RESET_SET_CAN).await;
        pause(300).await;
        rig.ping(GET_SYSTEM_DATA).await;
        assert_eq!(
            rig.states(),
            [
                SessionState::Resyncing,
                SessionState::Resyncing,
                SessionState::Negotiating
            ]
        );
        rig.push(b"CAN2 in use").await;
        rig.reset_and_dump().await;
        rig.finish_dump().await;
        rig.settle().await;
        rig.stop().await;
    }

    #[tokio::test]
    async fn cb_that_has_not_spoken_is_not_redone() {
        let mut rig = Rig::start(Some(limits(200, 200, 0)));
        // Nothing at all, then line noise, each for longer than both limits.
        pause(300).await;
        rig.push_raw(&[0x00, 0xe1, 0x00, 0x00]).await;
        pause(300).await;
        rig.ping(GET_SYSTEM_DATA).await;
        // A redo at that Ping would send getSystemData again, not the reset.
        rig.push(b"CAN2 in use").await;
        rig.reset_and_dump().await;
        rig.finish_dump().await;
        rig.settle().await;
        // And none was counted against the gap.
        rig.send(EngineCmd::RedoHandshake).await;
        rig.ping(GET_SYSTEM_DATA).await;
        rig.stop().await;
    }

    #[tokio::test]
    async fn redo_sends_queued_writes_and_reads_once_and_in_order() {
        let mut rig = Rig::start(Some(limits(0, 0, 0)));
        rig.sync().await;
        let _ = rig.events();

        let mut a = write_record();
        a.data = [0x11; 7];
        let mut b = write_record();
        b.data = [0x22; 7];
        rig.send(EngineCmd::RedoHandshake).await;
        rig.send(EngineCmd::WriteRegisters(vec![
            (a.clone(), Some("a".into())),
            (b.clone(), Some("b".into())),
        ]))
        .await;
        rig.send(EngineCmd::ReadRegister {
            unit_type: UnitType::AIRCON,
            unit_id: sample_record().unit_id,
            reg: RegId::new(0x05),
            zone: None,
        })
        .await;
        rig.to_dump().await;
        rig.finish_dump().await;
        rig.ping(ACK_CAN).await;

        let mut flush = write_record();
        flush.unit_id = sample_record().unit_id;
        let jz18 = crate::wire::build_jz18(UnitType::AIRCON, sample_record().unit_id);
        rig.ping(&crate::wire::build_set_can(&[a, b, flush, jz18]))
            .await;
        rig.push(&get_can_body(&[sample_record()])).await;
        let _ = recv_event(
            &mut rig.ev_rx,
            |e| matches!(e, EngineEvent::WriteFlushed(ids) if ids == &["a", "b"]),
        )
        .await;
        let _ = recv_event(&mut rig.ev_rx, |e| {
            matches!(e, EngineEvent::RegisterRead { data: Some(_), .. })
        })
        .await;
        rig.ping(ACK_CAN).await;
        rig.ping(EMPTY_SET_CAN).await;
        assert!(rig.events().is_empty(), "no second ack or read reply");
        rig.stop().await;
    }
}
