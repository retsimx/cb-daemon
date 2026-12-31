//! Sensor-pairing recovery, end to end against the simulated CB.
//!
//! The unit and sensor IDs are made up. The daemon runs with short limits. The
//! simulated CB can wait 200 ms for a reply between Pings, so by default the
//! engine's silence and unfinished limits are well above that.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
#[cfg(target_os = "linux")]
use std::os::unix::fs::FileTypeExt as _;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use aa_engine::{EngineCmd, HandshakeRedo};
use aa_frame::{FrameScanner, ScanItem};
use aa_registers::{CanRecord, Dest, RegId, SensorPairingWrite, UnitId, UnitType};
use cb_daemon::{
    App, AppHandle, Config, FeederSpec, MockLinkCtrl, RecoveryTiming, SimCb, WireEntry,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;

/// Generous, so a loaded machine doesn't fail a test that would pass.
const PATIENCE: Duration = Duration::from_secs(30);
const BLANK: [u8; 3] = [0; 3];

type Pairs = Vec<(u8, [u8; 3])>;

const fn sensor(n: u8) -> [u8; 3] {
    [0xa1, 0xb2, n]
}

/// Zones `1..=count`, each with its own sensor.
fn pairs(count: u8) -> Pairs {
    (1..=count).map(|zone| (zone, sensor(zone))).collect()
}

fn hex(uid: [u8; 3]) -> String {
    let [a, b, c] = uid;
    format!("{a:02x}{b:02x}{c:02x}")
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("cb-recovery-e2e-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn file(&self) -> PathBuf {
        self.0.join("sensor-pairings.json")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Write a pairing file, as an earlier run of the daemon would have.
fn preload(dir: &TempDir, pairs: &[(u8, [u8; 3])]) {
    let entries: Vec<Value> = pairs
        .iter()
        .map(|&(zone, uid)| json!({"unit_id": "abcde", "zone": zone, "sensor_uid": hex(uid)}))
        .collect();
    std::fs::write(dir.file(), json!({ "pairings": entries }).to_string()).unwrap();
}

/// The `(zone, sensor)` pairs in the file, `None` if it isn't there.
fn saved(path: &PathBuf) -> Option<Vec<(u64, String)>> {
    let text = std::fs::read_to_string(path).ok()?;
    let data: Value = serde_json::from_str(&text).ok()?;
    let entries = data["pairings"].as_array()?;
    Some(
        entries
            .iter()
            .map(|entry| {
                assert_eq!(entry["unit_id"], "abcde");
                (
                    entry["zone"].as_u64().unwrap(),
                    entry["sensor_uid"].as_str().unwrap().to_owned(),
                )
            })
            .collect(),
    )
}

fn in_file(pairs: &[(u8, [u8; 3])]) -> Vec<(u64, String)> {
    pairs
        .iter()
        .map(|&(zone, uid)| (u64::from(zone), hex(uid)))
        .collect()
}

async fn wait_saved(path: &PathBuf, pairs: &[(u8, [u8; 3])]) {
    let want = in_file(pairs);
    wait_until("the pairing file", async || {
        saved(path).as_ref() == Some(&want)
    })
    .await;
}

async fn wait_until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    timeout(PATIENCE, async {
        while !done().await {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

fn sim(zones: u8, paired: &[(u8, [u8; 3])]) -> SimCb {
    paired
        .iter()
        .fold(SimCb::new(zones), |cb, &(zone, uid)| cb.paired(zone, uid))
}

/// Whether the CB holds every one of `pairs`.
fn holds(cb: &SimCb, pairs: &[(u8, [u8; 3])]) -> bool {
    let held = cb.pairings();
    pairs.iter().all(|pair| held.contains(pair))
}

async fn wait_restored(cb: &SimCb, pairs: &[(u8, [u8; 3])]) {
    wait_until("the CB to get its pairings back", async || holds(cb, pairs)).await;
}

fn config(dir: &TempDir) -> Config {
    Config {
        bind: "127.0.0.1:0".parse().unwrap(),
        sensor_recovery_enabled: true,
        sensor_recovery_path: dir.file(),
        sensor_recovery_retry_interval: Duration::from_millis(500),
        ..Config::default()
    }
}

/// Short limits. No register check unless a test shortens `check_every`.
const fn timing() -> RecoveryTiming {
    RecoveryTiming {
        tick: Duration::from_millis(20),
        confirm: Duration::from_millis(100),
        check_every: Duration::from_secs(3600),
        check_timeout: Duration::from_secs(5),
        redo: HandshakeRedo {
            silence: Duration::from_secs(5),
            unfinished: Duration::from_secs(10),
            min_gap: Duration::from_millis(100),
        },
        load_limit: PATIENCE,
    }
}

async fn start(config: &Config, cb: &SimCb, timing: RecoveryTiming) -> (AppHandle, MockLinkCtrl) {
    let spec = FeederSpec::default().with_cb(cb.clone());
    App::spawn_mock_with_recovery(config, spec, timing)
        .await
        .expect("spawn daemon")
}

async fn stop(handle: AppHandle) {
    timeout(PATIENCE, handle.shutdown())
        .await
        .expect("shutdown hung")
        .expect("shutdown");
}

/// Payloads of every frame the engine has sent.
async fn sent(ctrl: &MockLinkCtrl) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for entry in ctrl.wire_history().await {
        let WireEntry::Tx(bytes) = entry else {
            continue;
        };
        for item in FrameScanner::new().push(&bytes).unwrap().items {
            if let ScanItem::Frame(frame) = item {
                out.push(frame.payload);
            }
        }
    }
    out
}

/// Every record the engine has sent in a `setCAN`, in order.
async fn sent_records(ctrl: &MockLinkCtrl) -> Vec<CanRecord> {
    sent(ctrl)
        .await
        .iter()
        .filter_map(|payload| payload.strip_prefix(b"setCAN "))
        .filter(|body| !body.is_empty())
        .flat_map(|body| CanRecord::parse_many(std::str::from_utf8(body).unwrap()).unwrap())
        .collect()
}

fn pairing_of(record: &CanRecord) -> Option<(u8, [u8; 3])> {
    (record.reg == RegId::new(0x12)).then(|| {
        let write = SensorPairingWrite::from(record.data);
        (write.zone, write.sensor_uid)
    })
}

async fn pairing_writes(ctrl: &MockLinkCtrl) -> Pairs {
    sent_records(ctrl)
        .await
        .iter()
        .filter_map(pairing_of)
        .collect()
}

async fn handshakes(ctrl: &MockLinkCtrl) -> usize {
    sent(ctrl)
        .await
        .iter()
        .filter(|payload| *payload == b"getSystemData")
        .count()
}

/// The register requests with a blank unit ID: three in each handshake and
/// dump, and three more for each register check.
async fn register_requests(ctrl: &MockLinkCtrl) -> usize {
    sent_records(ctrl)
        .await
        .iter()
        .filter(|record| record.unit_id == UnitId::ZERO)
        .count()
}

/// The engine only sends an empty `setCAN` once the dump is done.
async fn wait_synced(ctrl: &MockLinkCtrl) {
    wait_until("the first poll after the dump", async || {
        sent(ctrl).await.iter().any(|payload| payload == b"setCAN ")
    })
    .await;
    // Let the daemon take the dump in.
    sleep(Duration::from_millis(100)).await;
}

/// Recovery's register 12 commands on the spy. They never have a `msg_id`.
async fn recovery_writes(handle: &AppHandle) -> usize {
    handle
        .cmd_spy
        .lock()
        .await
        .iter()
        .filter(|cmd| {
            matches!(cmd, EngineCmd::WriteRegisters(records)
                if records.iter().any(|(rec, id)| rec.reg == RegId::new(0x12) && id.is_none()))
        })
        .count()
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// A connected client that keeps everything it's sent.
struct Client {
    ws: Ws,
    seen: Vec<Value>,
}

impl Client {
    async fn connect(handle: &AppHandle) -> Self {
        let url = format!("ws://{}/v1/mailbox-stream", handle.local_addr());
        let (ws, _) = timeout(PATIENCE, tokio_tungstenite::connect_async(&url))
            .await
            .expect("connect timeout")
            .expect("connect");
        let mut client = Self {
            ws,
            seen: Vec::new(),
        };
        client.wait(|msg| msg["type"] == "snapshot").await;
        client
    }

    async fn next(&mut self) -> Value {
        loop {
            match self.ws.next().await.expect("closed").expect("ws error") {
                Message::Text(text) => {
                    let msg: Value = serde_json::from_str(&text).unwrap();
                    self.seen.push(msg.clone());
                    return msg;
                }
                Message::Close(frame) => panic!("unexpected close: {frame:?}"),
                _ => {}
            }
        }
    }

    async fn wait(&mut self, wanted: impl Fn(&Value) -> bool + Send + Sync) -> Value {
        timeout(PATIENCE, async {
            loop {
                let msg = self.next().await;
                if wanted(&msg) {
                    return msg;
                }
            }
        })
        .await
        .expect("message timeout")
    }

    /// Read for `time`, so the socket is drained and pings are answered.
    async fn listen(&mut self, time: Duration) {
        let _ = timeout(time, async {
            loop {
                self.next().await;
            }
        })
        .await;
    }

    async fn send(&mut self, msg: Value) {
        self.ws
            .send(Message::Text(msg.to_string().into()))
            .await
            .unwrap();
    }

    async fn send_pairing(&mut self, msg_id: &str, zone: u8, uid: [u8; 3]) {
        self.send(json!({
            "type": "write", "msg_id": msg_id, "register": "12",
            "payload": {"sensor_uid": hex(uid), "zone": zone}
        }))
        .await;
    }

    async fn ack(&mut self, msg_id: &str) -> Value {
        if let Some(ack) = self
            .seen
            .iter()
            .find(|msg| msg["type"] == "ack" && msg["msg_id"] == msg_id)
        {
            return ack.clone();
        }
        self.wait(|msg| msg["type"] == "ack" && msg["msg_id"] == msg_id)
            .await
    }

    async fn pair(&mut self, msg_id: &str, zone: u8, uid: [u8; 3]) {
        self.send_pairing(msg_id, zone, uid).await;
        let ack = self.ack(msg_id).await;
        assert_eq!(ack["status"], "success", "{ack}");
    }
}

/// Check the wire never carries a pairing older than a client's newest one.
/// `initial` is the saved list at the start and `client` the client's writes in
/// the order sent. Every other register 12 write must agree with the list as it
/// stood at that point. Returns the list at the end.
fn check_write_order(
    wire: &[(u8, [u8; 3])],
    initial: &[(u8, [u8; 3])],
    client: &[(u8, [u8; 3])],
) -> Pairs {
    let mut list: BTreeMap<u8, [u8; 3]> = initial.iter().copied().collect();
    let mut next = 0;
    for (index, &(zone, uid)) in wire.iter().enumerate() {
        if client.get(next) == Some(&(zone, uid)) {
            next += 1;
            list.retain(|_, held| *held != uid);
            if uid == BLANK {
                list.remove(&zone);
            } else {
                list.insert(zone, uid);
            }
        } else {
            assert_eq!(
                list.get(&zone),
                Some(&uid),
                "write {index} on the wire is stale: zone {zone} sensor {}",
                hex(uid)
            );
        }
    }
    assert_eq!(
        next,
        client.len(),
        "not every client write reached the wire"
    );
    list.into_iter().collect()
}

#[tokio::test]
async fn restores_after_the_cb_announces_it_lost_everything() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = sim(3, &all).with_aa4();
    // Long enough that no write is retried, even on a loaded machine.
    let config = Config {
        sensor_recovery_retry_interval: Duration::from_secs(3),
        ..config(&dir)
    };
    let (handle, ctrl) = start(&config, &cb, timing()).await;
    wait_synced(&ctrl).await;
    assert_eq!(pairing_writes(&ctrl).await, []);

    cb.lose_pairings();
    wait_restored(&cb, &all).await;

    wait_until("three writes", async || {
        pairing_writes(&ctrl).await.len() >= 3
    })
    .await;
    assert_eq!(pairing_writes(&ctrl).await, all);
    assert_eq!(recovery_writes(&handle).await, 3);
    assert_eq!(handshakes(&ctrl).await, 1);
    stop(handle).await;
}

#[tokio::test]
async fn a_register_check_finds_a_quiet_loss() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = sim(3, &all);
    // The tick is long enough that the CB takes each half of a check before
    // the next is queued.
    let timing = RecoveryTiming {
        tick: Duration::from_millis(300),
        check_every: Duration::from_millis(500),
        ..timing()
    };
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;
    wait_synced(&ctrl).await;

    cb.lose_pairings_quietly();
    wait_restored(&cb, &all).await;

    // Two frames a check, as at startup. The engine's own reg 07 reply can
    // share the second one.
    let frames: Vec<String> = sent(&ctrl)
        .await
        .into_iter()
        .map(|frame| String::from_utf8(frame).unwrap())
        .collect();
    let reset = "0701000000600000000000000";
    let dump = "0801000000600000000000000 0801000000236000000000000";
    let count = |wanted: &str| frames.iter().filter(|frame| frame.contains(wanted)).count();
    assert!(count(reset) >= 2, "startup and at least one check");
    assert!(count(dump) >= 2);
    assert!(
        frames
            .iter()
            .all(|frame| !(frame.contains(reset) && frame.contains(dump)))
    );
    assert_eq!(handshakes(&ctrl).await, 1);
    stop(handle).await;
}

#[tokio::test]
async fn restores_after_a_restart_with_no_client() {
    let dir = TempDir::new();
    let all = pairs(3);

    let cb = SimCb::new(3);
    let (handle, _ctrl) = start(&config(&dir), &cb, timing()).await;
    let mut client = Client::connect(&handle).await;
    for &(zone, uid) in &all {
        client.pair(&format!("w{zone}"), zone, uid).await;
    }
    wait_saved(&dir.file(), &all).await;
    drop(client);
    stop(handle).await;

    // Both restarted, and the CB has forgotten everything.
    let cb = SimCb::new(3);
    let (handle, ctrl) = start(&config(&dir), &cb, timing()).await;
    wait_restored(&cb, &all).await;
    assert!(pairing_writes(&ctrl).await.len() >= 3);
    stop(handle).await;
}

#[tokio::test]
async fn a_due_save_happens_at_shutdown() {
    let dir = TempDir::new();
    // The task runs once, at startup, so only shutdown can save.
    let timing = RecoveryTiming {
        tick: Duration::from_secs(3600),
        ..timing()
    };
    let cb = SimCb::new(2);
    let (handle, _ctrl) = start(&config(&dir), &cb, timing).await;
    let mut client = Client::connect(&handle).await;
    client.pair("w1", 1, sensor(1)).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(saved(&dir.file()), None);

    drop(client);
    stop(handle).await;
    assert_eq!(saved(&dir.file()), Some(in_file(&[(1, sensor(1))])));
}

#[tokio::test]
async fn restores_after_a_power_cycle_seen_as_silence() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = sim(3, &all);
    let mut timing = timing();
    timing.redo.silence = Duration::from_secs(1);
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;
    wait_synced(&ctrl).await;

    cb.set_silent(true);
    cb.lose_pairings_quietly();
    sleep(Duration::from_millis(1500)).await;
    assert_eq!(pairing_writes(&ctrl).await, []);
    cb.set_silent(false);

    wait_restored(&cb, &all).await;
    assert!(handshakes(&ctrl).await >= 2);
    stop(handle).await;
}

/// Records in the biggest `setCAN` the engine has sent.
async fn biggest_frame(ctrl: &MockLinkCtrl) -> usize {
    sent(ctrl)
        .await
        .iter()
        .filter_map(|payload| payload.strip_prefix(b"setCAN "))
        .map(|body| {
            std::str::from_utf8(body)
                .unwrap()
                .split_whitespace()
                .count()
        })
        .max()
        .unwrap_or(0)
}

/// The biggest frame of normal running: the second half of a register check
/// with the engine's reg 07 reply.
const NORMAL_FRAME: usize = 3;

#[tokio::test]
async fn checks_due_during_a_long_silence_do_not_pile_up() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = sim(3, &all);
    // The tick is long enough that the CB takes one command before the next.
    let mut timing = RecoveryTiming {
        tick: Duration::from_millis(200),
        check_every: Duration::from_millis(200),
        check_timeout: Duration::from_millis(200),
        ..timing()
    };
    timing.redo.silence = Duration::from_secs(1);
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;
    wait_synced(&ctrl).await;

    cb.set_silent(true);
    cb.lose_pairings_quietly();
    let before = register_requests(&ctrl).await;
    let spied = handle.cmd_spy.lock().await.len();
    sleep(Duration::from_secs(6)).await;
    assert!(
        handle.cmd_spy.lock().await.len() >= spied + 10,
        "not many checks came due"
    );
    assert_eq!(register_requests(&ctrl).await, before, "not silent");
    cb.set_silent(false);

    wait_restored(&cb, &all).await;
    sleep(Duration::from_secs(1)).await;
    let biggest = biggest_frame(&ctrl).await;
    assert!(biggest <= NORMAL_FRAME, "{biggest} records in one frame");
    stop(handle).await;
}

#[tokio::test]
async fn a_silence_in_the_middle_of_a_round_does_not_pile_up() {
    let dir = TempDir::new();
    let all = pairs(8);
    preload(&dir, &all);
    let cb = SimCb::new(8);
    let mut timing = RecoveryTiming {
        tick: Duration::from_millis(200),
        ..timing()
    };
    timing.redo.silence = Duration::from_secs(1);
    let config = Config {
        sensor_recovery_retry_interval: Duration::from_secs(3),
        ..config(&dir)
    };
    let (handle, ctrl) = start(&config, &cb, timing).await;
    wait_until("the first write of the round", async || {
        !pairing_writes(&ctrl).await.is_empty()
    })
    .await;

    cb.set_silent(true);
    cb.lose_pairings_quietly();
    let spied = recovery_writes(&handle).await;
    sleep(Duration::from_secs(3)).await;
    assert!(
        recovery_writes(&handle).await >= spied + 5,
        "the round didn't carry on while silent"
    );
    cb.set_silent(false);

    wait_restored(&cb, &all).await;
    sleep(Duration::from_secs(1)).await;
    let biggest = biggest_frame(&ctrl).await;
    assert!(biggest <= NORMAL_FRAME, "{biggest} records in one frame");
    stop(handle).await;
}

/// Home Assistant's client numbers its messages from `req-1` again each time it
/// reconnects.
#[tokio::test]
async fn reused_msg_ids_keep_the_newest_pairing() {
    let dir = TempDir::new();
    let cb = SimCb::new(2);
    let (handle, ctrl) = start(&config(&dir), &cb, timing()).await;
    wait_synced(&ctrl).await;
    let queued = async |count: usize| {
        wait_until("the writes to be queued", async || {
            handle.cmd_spy.lock().await.len() == count
        })
        .await;
        // The spy sees a write just before the engine does.
        sleep(Duration::from_millis(100)).await;
    };

    // Nothing can go out, as in a power cut.
    cb.set_silent(true);
    sleep(Duration::from_millis(300)).await;
    let mut first = Client::connect(&handle).await;
    first
        .send(json!({
            "type": "write", "msg_id": "req-1", "register": "01", "payload": "20030101000000"
        }))
        .await;
    first.send_pairing("req-2", 1, sensor(1)).await;
    queued(2).await;
    drop(first);
    let mut second = Client::connect(&handle).await;
    second.send_pairing("req-1", 1, sensor(2)).await;
    queued(3).await;
    cb.set_silent(false);

    let newest = [(1, sensor(2))];
    wait_restored(&cb, &newest).await;
    wait_saved(&dir.file(), &newest).await;
    cb.lose_pairings();
    wait_restored(&cb, &newest).await;
    assert_eq!(
        pairing_writes(&ctrl).await,
        [(1, sensor(1)), (1, sensor(2)), (1, sensor(2))]
    );
    drop(second);
    stop(handle).await;
}

#[tokio::test]
async fn an_unanswered_check_redoes_the_handshake_once_then_restores() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = sim(3, &all);
    // Restoring has to finish before the next check, or the zones coming
    // back count as an answer.
    let timing = RecoveryTiming {
        check_every: Duration::from_secs(3),
        check_timeout: Duration::from_secs(1),
        ..timing()
    };
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;
    wait_synced(&ctrl).await;

    cb.ignore_register_requests(true);
    cb.lose_pairings_quietly();
    wait_restored(&cb, &all).await;
    assert_eq!(handshakes(&ctrl).await, 2);

    // Two more checks go unanswered without another handshake.
    let before = register_requests(&ctrl).await;
    wait_until("two more checks", async || {
        register_requests(&ctrl).await >= before + 6
    })
    .await;
    sleep(Duration::from_millis(1500)).await;
    assert_eq!(handshakes(&ctrl).await, 2);
    stop(handle).await;
}

#[tokio::test]
async fn a_dead_sensor_is_retried_alone_then_given_up() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = SimCb::new(3).dead(sensor(3));
    let config = Config {
        sensor_recovery_retry_interval: Duration::from_millis(1500),
        sensor_recovery_max_attempts: 3,
        ..config(&dir)
    };
    let (handle, ctrl) = start(&config, &cb, timing()).await;

    let zone3 = |writes: &Pairs| writes.iter().filter(|(zone, _)| *zone == 3).count();
    wait_until("three attempts at zone 3", async || {
        zone3(&pairing_writes(&ctrl).await) >= 3
    })
    .await;
    sleep(Duration::from_secs(4)).await;

    let writes = pairing_writes(&ctrl).await;
    let mut want = all.clone();
    want.extend([all[2], all[2]]);
    assert_eq!(writes, want, "zones 1 and 2 once, zone 3 three times");
    stop(handle).await;
}

#[tokio::test]
async fn client_pairings_are_learned_moved_and_cleared() {
    let dir = TempDir::new();
    let cb = SimCb::new(3);
    // No restoring while the test is still setting things up.
    let timing = RecoveryTiming {
        confirm: Duration::from_secs(60),
        ..timing()
    };
    let (handle, _ctrl) = start(&config(&dir), &cb, timing).await;
    let mut client = Client::connect(&handle).await;
    let (a, b, c) = (sensor(1), sensor(2), sensor(3));

    client.pair("learn", 1, a).await;
    wait_saved(&dir.file(), &[(1, a)]).await;
    client.pair("move", 2, a).await;
    wait_saved(&dir.file(), &[(2, a)]).await;
    client.pair("second", 1, b).await;
    wait_saved(&dir.file(), &[(1, b), (2, a)]).await;
    client.pair("clear", 2, BLANK).await;
    wait_saved(&dir.file(), &[(1, b)]).await;

    // Writes the daemon turns down.
    for (msg_id, payload) in [
        (
            "unknown-field",
            json!({"sensor_uid": hex(c), "zone": 2, "name": "x"}),
        ),
        (
            "read-only",
            json!({"sensor_uid": hex(c), "zone": 2, "pairing": true}),
        ),
        ("bad-id", json!({"sensor_uid": "zzzzzz", "zone": 2})),
        ("short-raw", json!("a1b2")),
    ] {
        client
            .send(json!({
                "type": "write", "msg_id": msg_id, "register": "12", "payload": payload
            }))
            .await;
        let ack = client.ack(msg_id).await;
        assert_eq!(ack["status"], "error", "{ack}");
    }
    // Writes it sends on, which aren't pairings to keep.
    for (msg_id, unit_type, payload) in [
        ("zone-11", "07", json!("a1b2030b000000")),
        ("zone-0", "07", json!("a1b20300000000")),
        ("other-unit-type", "08", json!("a1b20302000000")),
    ] {
        client
            .send(json!({
                "type": "write", "msg_id": msg_id, "unit_type": unit_type,
                "register": "12", "payload": payload
            }))
            .await;
        let ack = client.ack(msg_id).await;
        assert_eq!(ack["status"], "success", "{ack}");
    }
    // A raw write is learned like a typed one. It's saved after all the writes
    // above have been dealt with.
    client
        .send(json!({
            "type": "write", "msg_id": "raw", "register": "12", "payload": "a1b20303000000"
        }))
        .await;
    client.ack("raw").await;
    wait_saved(&dir.file(), &[(1, b), (3, c)]).await;
    drop(client);
    stop(handle).await;
}

#[derive(Clone, Default)]
struct Log(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// Every task runs on this thread, so the engine's lines are caught here.
#[tokio::test]
async fn a_handshake_that_keeps_failing_logs_once_and_then_the_success() {
    // With only one subscriber registered, tracing lets whichever thread hits
    // a log line first decide if it's ever enabled.
    let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let lines = |text: &str| {
        String::from_utf8(log.0.lock().unwrap().clone())
            .unwrap()
            .matches(text)
            .count()
    };

    let dir = TempDir::new();
    let cb = SimCb::new(1);
    cb.ignore_dump(true);
    let mut timing = timing();
    timing.redo.unfinished = Duration::from_millis(500);
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;
    wait_until("three redone handshakes", async || {
        handshakes(&ctrl).await >= 4
    })
    .await;
    assert_eq!(lines("redoing the CB handshake"), 1);
    assert_eq!(lines("CB handshake finished after redoing it"), 0);

    cb.ignore_dump(false);
    wait_synced(&ctrl).await;
    assert_eq!(lines("redoing the CB handshake"), 1);
    assert_eq!(lines("CB handshake finished after redoing it"), 1);
    stop(handle).await;
}

#[tokio::test]
async fn register_12_from_the_cb_is_not_learned() {
    let dir = TempDir::new();
    let cb = SimCb::new(3);
    let timing = RecoveryTiming {
        confirm: Duration::from_secs(60),
        ..timing()
    };
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;
    let mut client = Client::connect(&handle).await;
    wait_synced(&ctrl).await;

    let record = CanRecord {
        unit_type: UnitType::AIRCON,
        dest: Dest::Tablet,
        unit_id: UnitId::try_new(0x0_ABCDE).unwrap(),
        reg: RegId::new(0x12),
        data: [0xa1, 0xb2, 0x01, 0x01, 0, 0, 0],
    };
    ctrl.push_from_cb(format!("getCAN 1 {}", record.to_wire()).as_bytes())
        .await;
    client
        .wait(|msg| msg["type"] == "event" && msg["register"] == "12")
        .await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(saved(&dir.file()), None);

    client.pair("w2", 2, sensor(2)).await;
    wait_saved(&dir.file(), &[(2, sensor(2))]).await;
    drop(client);
    stop(handle).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_change_during_recovery_wins() {
    let dir = TempDir::new();
    let all = pairs(8);
    preload(&dir, &all);
    let cb = SimCb::new(8);
    let timing = RecoveryTiming {
        tick: Duration::from_millis(200),
        ..timing()
    };
    let config = Config {
        sensor_recovery_retry_interval: Duration::from_secs(3),
        ..config(&dir)
    };
    let (handle, ctrl) = start(&config, &cb, timing).await;
    let mut client = Client::connect(&handle).await;
    wait_until("the first write of the round", async || {
        !pairing_writes(&ctrl).await.is_empty()
    })
    .await;

    // A new sensor for a zone not sent yet, a sensor already sent moved to
    // another one, one not sent yet moved, and a zone cleared.
    let changes = [
        (8, sensor(0x18)),
        (7, sensor(1)),
        (2, sensor(6)),
        (5, BLANK),
    ];
    for (n, &(zone, uid)) in changes.iter().enumerate() {
        client.send_pairing(&format!("c{n}"), zone, uid).await;
    }
    for n in 0..changes.len() {
        assert_eq!(client.ack(&format!("c{n}")).await["status"], "success");
    }

    let want: Pairs = vec![
        (2, sensor(6)),
        (3, sensor(3)),
        (4, sensor(4)),
        (7, sensor(1)),
        (8, sensor(0x18)),
    ];
    wait_restored(&cb, &want).await;
    wait_saved(&dir.file(), &want).await;
    client.listen(Duration::from_secs(1)).await;

    let wire = pairing_writes(&ctrl).await;
    assert_eq!(check_write_order(&wire, &all, &changes), want);
    for gone in [(8, sensor(8)), (6, sensor(6)), (5, sensor(5))] {
        assert!(
            !wire.contains(&gone),
            "{gone:?} was sent after being replaced"
        );
    }
    drop(client);
    stop(handle).await;
}

/// A repeatable spread of numbers.
struct Rng(u64);

impl Rng {
    const fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_writes_racing_recovery_keep_their_order() {
    const ROUNDS: u8 = 30;
    let dir = TempDir::new();
    let initial = pairs(8);
    preload(&dir, &initial);
    let cb = sim(8, &initial);
    let timing = RecoveryTiming {
        tick: Duration::from_millis(10),
        confirm: Duration::from_millis(30),
        ..timing()
    };
    let config = Config {
        sensor_recovery_retry_interval: Duration::from_millis(200),
        sensor_recovery_max_attempts: 10,
        ..config(&dir)
    };
    let (handle, ctrl) = start(&config, &cb, timing).await;
    let mut client = Client::connect(&handle).await;
    wait_synced(&ctrl).await;

    let mut rng = Rng(7);
    let mut list: BTreeMap<u8, [u8; 3]> = initial.iter().copied().collect();
    let mut changes: Pairs = Vec::new();
    for round in 0..ROUNDS {
        // Wait for the last round to be over.
        let mut count = pairing_writes(&ctrl).await.len();
        loop {
            client.listen(Duration::from_millis(400)).await;
            let now = pairing_writes(&ctrl).await.len();
            if now == count {
                break;
            }
            count = now;
        }
        cb.lose_pairings();
        wait_until("a round to start", async || {
            pairing_writes(&ctrl).await.len() > count
        })
        .await;
        sleep(Duration::from_millis(rng.below(80))).await;

        let mut ids = Vec::new();
        for n in 0..=rng.below(3) {
            let zone = u8::try_from(rng.below(8)).unwrap() + 1;
            let uid = match rng.below(4) {
                // Move a sensor that's in use.
                0 | 1 => *list
                    .values()
                    .nth(usize::try_from(rng.below(list.len() as u64)).unwrap())
                    .unwrap(),
                2 if list.len() > 4 => BLANK,
                _ => [0xc0, round, u8::try_from(n).unwrap()],
            };
            list.retain(|_, held| *held != uid);
            if uid == BLANK {
                list.remove(&zone);
            } else {
                list.insert(zone, uid);
            }
            changes.push((zone, uid));
            ids.push(format!("r{round}-{n}"));
            client.send_pairing(ids.last().unwrap(), zone, uid).await;
            sleep(Duration::from_millis(rng.below(15))).await;
        }
        for id in ids {
            assert_eq!(client.ack(&id).await["status"], "success");
        }
        let want: Pairs = list.iter().map(|(&zone, &uid)| (zone, uid)).collect();
        wait_restored(&cb, &want).await;
        client.seen.clear();
    }

    let want: Pairs = list.into_iter().collect();
    wait_saved(&dir.file(), &want).await;
    let wire = pairing_writes(&ctrl).await;
    assert_eq!(check_write_order(&wire, &initial, &changes), want);
    assert!(wire.len() > changes.len() + usize::from(ROUNDS));
    drop(client);
    stop(handle).await;
}

#[tokio::test]
async fn a_client_sees_nothing_new() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = sim(3, &all);
    let mut timing = timing();
    timing.check_every = Duration::from_millis(400);
    timing.redo.silence = Duration::from_secs(1);
    let (handle, _ctrl) = start(&config(&dir), &cb, timing).await;
    let mut client = Client::connect(&handle).await;

    // An announced loss, then a power cycle that redoes the handshake.
    cb.lose_pairings();
    wait_restored(&cb, &all).await;
    client.listen(Duration::from_secs(1)).await;
    cb.set_silent(true);
    cb.lose_pairings_quietly();
    client.listen(Duration::from_millis(1500)).await;
    cb.set_silent(false);
    client
        .wait(|msg| msg["type"] == "status" && msg["state"] == "negotiating")
        .await;
    client
        .wait(|msg| msg["type"] == "status" && msg["state"] == "synced")
        .await;
    wait_restored(&cb, &all).await;
    client.listen(Duration::from_secs(1)).await;
    assert!(recovery_writes(&handle).await >= 6);
    assert!(
        client.seen.iter().all(|msg| msg["type"] != "ack"),
        "no ack without a write"
    );

    client.pair("mine", 1, sensor(1)).await;
    client.listen(Duration::from_secs(1)).await;
    let acks = client.seen.iter().filter(|msg| msg["type"] == "ack");
    assert_eq!(acks.count(), 1);

    for msg in &client.seen {
        let fields: &[&str] = match msg["type"].as_str().unwrap() {
            "status" => &["type", "state", "detail"],
            "snapshot" => &["type", "units"],
            "event" => &[
                "type",
                "unit_type",
                "unit_id",
                "register",
                "zone",
                "payload",
            ],
            "ack" => &["type", "msg_id", "status", "reason"],
            other => panic!("unexpected message type {other}: {msg}"),
        };
        let extra = msg
            .as_object()
            .unwrap()
            .keys()
            .find(|key| !fields.contains(&key.as_str()));
        assert_eq!(extra, None, "{msg}");
        if msg["type"] == "status" {
            let state = msg["state"].as_str().unwrap();
            assert!(["negotiating", "synced", "resyncing"].contains(&state));
        }
    }
    drop(client);
    stop(handle).await;
}

#[tokio::test]
async fn the_idle_power_off_still_fires_during_recovery() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    // Nothing ever reports, so recovery keeps trying.
    let cb = all.iter().fold(SimCb::new(3), |cb, &(_, uid)| cb.dead(uid));
    let idle = Duration::from_secs(3);
    let config = Config {
        ws_idle_timeout: idle,
        sensor_recovery_max_attempts: 10,
        sensor_recovery_retry_interval: Duration::from_secs(1),
        ..config(&dir)
    };
    let started = Instant::now();
    let (handle, ctrl) = start(&config, &cb, timing()).await;

    let power_off = |records: &[CanRecord]| records.iter().position(|r| r.reg == RegId::new(0x05));
    wait_until("the power-off", async || {
        power_off(&sent_records(&ctrl).await).is_some()
    })
    .await;
    let after = started.elapsed();
    assert!(
        after >= idle && after < idle + Duration::from_secs(5),
        "{after:?}"
    );

    wait_until("recovery to carry on", async || {
        let records = sent_records(&ctrl).await;
        let at = power_off(&records).unwrap();
        records[at..].iter().filter_map(pairing_of).count() >= 3
    })
    .await;
    let records = sent_records(&ctrl).await;
    let at = power_off(&records).unwrap();
    assert!(records[..at].iter().filter_map(pairing_of).count() >= 3);
    let reg05: Vec<&CanRecord> = records
        .iter()
        .filter(|r| r.reg == RegId::new(0x05))
        .collect();
    assert_eq!(reg05.len(), 1);
    assert_eq!(reg05[0].data, [0x00, 0x01, 0x03, 0x30, 0x00, 0x01, 0x00]);
    stop(handle).await;
}

#[tokio::test]
async fn recovery_only_sends_pairings_and_register_requests() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = sim(3, &all);
    let timing = RecoveryTiming {
        check_every: Duration::from_secs(3),
        check_timeout: Duration::from_secs(1),
        ..timing()
    };
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;
    wait_synced(&ctrl).await;

    // Found by a check, then a check that goes unanswered.
    cb.lose_pairings_quietly();
    wait_restored(&cb, &all).await;
    // One more answered check, so the daemon has seen the zones come back.
    let before = register_requests(&ctrl).await;
    wait_until("another check", async || {
        register_requests(&ctrl).await >= before + 3
    })
    .await;
    sleep(Duration::from_millis(500)).await;
    cb.ignore_register_requests(true);
    cb.lose_pairings_quietly();
    wait_restored(&cb, &all).await;
    assert!(handshakes(&ctrl).await >= 2);

    let e08 = UnitType::new(0x08);
    let token = [0x36, 0, 0, 0, 0, 0, 0];
    let mut kinds = [0_u32; 4];
    for record in sent_records(&ctrl).await {
        assert_eq!(record.dest, Dest::ControlBox);
        let zero_data = record.data == [0; 7];
        let kind = match record.reg.get() {
            0x12 if record.unit_type == UnitType::AIRCON && record.unit_id != UnitId::ZERO => 0,
            0x06 if record.unit_id == UnitId::ZERO && zero_data => 1,
            0x02 if record.unit_id == UnitId::ZERO
                && record.unit_type == e08
                && record.data == token =>
            {
                2
            }
            0x07 if zero_data && record.unit_id != UnitId::ZERO => 3,
            _ => panic!("unexpected record {}", record.to_wire()),
        };
        kinds[kind] += 1;
    }
    assert!(kinds.iter().all(|&count| count > 0), "{kinds:?}");
    stop(handle).await;
}

#[tokio::test]
async fn recovery_off_changes_nothing() {
    let dir = TempDir::new();
    let parent = dir.0.join("not-made");
    let config = Config {
        sensor_recovery_enabled: false,
        sensor_recovery_path: parent.join("sensor-pairings.json"),
        ..config(&dir)
    };
    let mut timing = timing();
    timing.check_every = Duration::from_millis(200);
    timing.redo.silence = Duration::from_millis(500);
    let cb = SimCb::new(3);
    let (handle, ctrl) = start(&config, &cb, timing).await;
    let mut client = Client::connect(&handle).await;
    client.pair("w1", 1, sensor(1)).await;
    cb.lose_pairings();
    client.listen(Duration::from_secs(1)).await;

    cb.set_silent(true);
    client.listen(Duration::from_millis(1500)).await;
    cb.set_silent(false);
    client.listen(Duration::from_secs(2)).await;

    assert!(!parent.exists());
    assert_eq!(pairing_writes(&ctrl).await, [(1, sensor(1))]);
    assert_eq!(handshakes(&ctrl).await, 1);
    assert_eq!(register_requests(&ctrl).await, 3, "the startup ones only");
    assert_eq!(recovery_writes(&handle).await, 0);
    let spy = handle.cmd_spy.lock().await.clone();
    assert!(
        matches!(spy.as_slice(), [EngineCmd::WriteRegisters(records)] if records[0].1.is_some()),
        "only the client's write: {spy:?}"
    );
    drop(client);
    stop(handle).await;
}

#[tokio::test]
async fn a_healthy_system_is_left_alone() {
    let dir = TempDir::new();
    let all = pairs(3);
    preload(&dir, &all);
    let cb = sim(3, &all);
    let timing = RecoveryTiming {
        check_every: Duration::from_millis(300),
        ..timing()
    };
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;

    // Startup and four checks.
    wait_until("four register checks", async || {
        register_requests(&ctrl).await >= 3 * 5
    })
    .await;
    assert_eq!(pairing_writes(&ctrl).await, []);
    assert_eq!(handshakes(&ctrl).await, 1);
    assert_eq!(saved(&dir.file()), Some(in_file(&all)));
    stop(handle).await;
}

#[tokio::test]
async fn a_corrupt_file_is_moved_aside_and_the_daemon_serves() {
    let dir = TempDir::new();
    std::fs::write(dir.file(), "not json").unwrap();
    let cb = SimCb::new(2);
    let (handle, _ctrl) = start(&config(&dir), &cb, timing()).await;
    let mut client = Client::connect(&handle).await;
    client.pair("w1", 1, sensor(1)).await;
    wait_saved(&dir.file(), &[(1, sensor(1))]).await;
    let kept = dir.0.join("sensor-pairings.json.corrupt-1");
    assert_eq!(std::fs::read_to_string(kept).unwrap(), "not json");
    drop(client);
    stop(handle).await;
}

#[tokio::test]
async fn a_path_that_cannot_be_written_still_serves_and_restores() {
    let dir = TempDir::new();
    let blocker = dir.0.join("a-file");
    std::fs::write(&blocker, "in the way").unwrap();
    let config = Config {
        sensor_recovery_path: blocker.join("sensor-pairings.json"),
        ..config(&dir)
    };
    let cb = SimCb::new(2);
    let (handle, _ctrl) = start(&config, &cb, timing()).await;
    let mut client = Client::connect(&handle).await;
    client.pair("w1", 1, sensor(1)).await;
    client.listen(Duration::from_millis(300)).await;

    cb.lose_pairings();
    wait_restored(&cb, &[(1, sensor(1))]).await;
    assert_eq!(std::fs::read_to_string(&blocker).unwrap(), "in the way");
    drop(client);
    stop(handle).await;
}

#[tokio::test]
async fn a_failed_save_waits_for_the_next_pairing() {
    let dir = TempDir::new();
    // The temporary file can't be created over a directory.
    let temp = dir.0.join("sensor-pairings.json.tmp");
    std::fs::create_dir(&temp).unwrap();
    let cb = SimCb::new(2);
    let (handle, _ctrl) = start(&config(&dir), &cb, timing()).await;
    let mut client = Client::connect(&handle).await;
    client.pair("w1", 1, sensor(1)).await;
    client.listen(Duration::from_secs(1)).await;

    std::fs::remove_dir(&temp).unwrap();
    client.listen(Duration::from_secs(1)).await;
    assert_eq!(saved(&dir.file()), None, "no retry on its own");

    client.pair("w2", 2, sensor(2)).await;
    wait_saved(&dir.file(), &[(1, sensor(1)), (2, sensor(2))]).await;
    drop(client);
    stop(handle).await;
}

/// Opening a FIFO blocks until something opens the other end, which is as good
/// as a disk that has stopped answering.
fn make_fifo(path: &PathBuf) {
    let made = Command::new("mkfifo").arg(path).status().expect("mkfifo");
    assert!(made.success());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_stuck_save_blocks_neither_recovery_nor_shutdown() {
    let dir = TempDir::new();
    make_fifo(&dir.0.join("sensor-pairings.json.tmp"));
    let cb = SimCb::new(2);
    let (handle, _ctrl) = start(&config(&dir), &cb, timing()).await;
    let mut client = Client::connect(&handle).await;
    client.pair("w1", 1, sensor(1)).await;
    client.listen(Duration::from_millis(300)).await;
    client.pair("w2", 2, sensor(2)).await;

    let all = [(1, sensor(1)), (2, sensor(2))];
    wait_restored(&cb, &all).await;
    cb.lose_pairings();
    wait_restored(&cb, &all).await;
    drop(client);

    let started = Instant::now();
    stop(handle).await;
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(saved(&dir.file()), None);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_stuck_load_does_not_block_shutdown() {
    let dir = TempDir::new();
    make_fifo(&dir.file());
    let timing = RecoveryTiming {
        load_limit: Duration::from_secs(600),
        ..timing()
    };
    let (handle, ctrl) = start(&config(&dir), &SimCb::new(1), timing).await;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(sent(&ctrl).await.len(), 0, "waiting for the file");
    stop(handle).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_hung_load_is_given_up_and_stays_off() {
    let dir = TempDir::new();
    make_fifo(&dir.file());
    let timing = RecoveryTiming {
        check_every: Duration::from_millis(100),
        load_limit: Duration::from_millis(500),
        ..timing()
    };
    let cb = SimCb::new(2);
    let started = Instant::now();
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;

    let mut client = Client::connect(&handle).await;
    assert!(started.elapsed() >= Duration::from_millis(500));
    wait_synced(&ctrl).await;
    client.pair("w1", 1, sensor(1)).await;

    // The load finishes now. Opening the other end is enough, a pipe is never
    // read.
    let writer = std::fs::OpenOptions::new().write(true).open(dir.file());
    drop(writer.unwrap());
    cb.lose_pairings();
    client.listen(Duration::from_secs(1)).await;

    assert!(dir.file().metadata().unwrap().file_type().is_fifo());
    assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 1);
    assert_eq!(pairing_writes(&ctrl).await, [(1, sensor(1))]);
    assert_eq!(register_requests(&ctrl).await, 3, "no register checks");
    drop(client);
    stop(handle).await;
}

#[tokio::test]
async fn a_stopped_engine_gets_nothing_more() {
    let dir = TempDir::new();
    let all = pairs(2);
    preload(&dir, &all);
    let cb = sim(2, &all);
    let timing = RecoveryTiming {
        check_every: Duration::from_millis(100),
        ..timing()
    };
    let (handle, ctrl) = start(&config(&dir), &cb, timing).await;
    wait_synced(&ctrl).await;

    ctrl.close().await;
    sleep(Duration::from_millis(300)).await;
    let before = handle.cmd_spy.lock().await.len();
    sleep(Duration::from_secs(1)).await;
    assert_eq!(handle.cmd_spy.lock().await.len(), before);
    stop(handle).await;
}
