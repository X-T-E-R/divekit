use divekit_desktop::desktop::{FakeDesktop, FocusCandidate, MonitorInfo, Rect};
use divekit_devices::*;
use std::io::{self, BufRead, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).expect("mode or endpoint arg required");

    if mode == "read" {
        let mut buf = Vec::new();
        io::stdin().read_to_end(&mut buf).unwrap();
        match rmp_serde::from_slice::<DeviceIpcWireRequest>(&buf) {
            Ok(w) => println!("{}", serde_json::to_string(&w).unwrap()),
            Err(e) => println!("{}", serde_json::json!({ "error": e.to_string() })),
        }
        return;
    }

    if mode == "scalar" {
        let mut buf = Vec::new();
        io::stdin().read_to_end(&mut buf).unwrap();
        let v = rmp_serde::from_slice::<(u64, i64, f32, Vec<i32>, Option<String>, String)>(&buf)
            .unwrap();
        assert_eq!(
            v,
            (
                u64::MAX,
                i64::MIN,
                1.5f32,
                vec![-2147483648, 0, 2147483647],
                None,
                "跨端".to_string()
            )
        );
        io::stdout()
            .write_all(&rmp_serde::to_vec_named(&v).unwrap())
            .unwrap();
        return;
    }

    if mode == "bounds" {
        let mut buf = Vec::new();
        io::stdin().read_to_end(&mut buf).unwrap();
        let v = rmp_serde::from_slice::<(Vec<u64>, Vec<i64>)>(&buf).unwrap();
        assert_eq!(
            v.0,
            vec![
                4_294_967_296u64,
                9_007_199_254_740_991u64,
                9_007_199_254_740_992u64,
                u64::MAX,
            ]
        );
        assert_eq!(
            v.1,
            vec![
                -2_147_483_649i64,
                -9_007_199_254_740_991i64,
                -9_007_199_254_740_992i64,
                i64::MIN,
            ]
        );
        io::stdout()
            .write_all(&rmp_serde::to_vec_named(&v).unwrap())
            .unwrap();
        return;
    }

    if mode == "scalar_f64" {
        let mut buf = Vec::new();
        io::stdin().read_to_end(&mut buf).unwrap();
        let v = rmp_serde::from_slice::<f64>(&buf).unwrap();
        assert!(v == 0.0 && v.is_sign_negative(), "expected -0.0, got {v}");
        io::stdout()
            .write_all(&rmp_serde::to_vec_named(&v).unwrap())
            .unwrap();
        return;
    }

    let endpoint = PathBuf::from(mode);
    let host_token = args
        .get(2)
        .cloned()
        .unwrap_or_else(|| "isolated-test-token".to_string());
    let two_monitors = args.get(3).map(|s| s == "two").unwrap_or(false);

    let fake = if two_monitors {
        Arc::new(
            FakeDesktop::with_monitors(vec![
                MonitorInfo {
                    id: "primary".into(),
                    bounds: Rect {
                        x: 0,
                        y: 0,
                        width: 1280,
                        height: 720,
                    },
                    scale_factor: 1.0,
                    primary: true,
                    work_area: None,
                },
                MonitorInfo {
                    id: "secondary".into(),
                    bounds: Rect {
                        x: 1280,
                        y: 0,
                        width: 800,
                        height: 600,
                    },
                    scale_factor: 1.0,
                    primary: false,
                    work_area: None,
                },
            ])
            .unwrap(),
        )
    } else {
        Arc::new(FakeDesktop::new())
    };
    fake.set_windows(Some(vec![FocusCandidate {
        id: "0x1234".into(),
        title: "DemoWin".into(),
        app: Some("demo.exe".into()),
        class: None,
    }]));

    let rt = DeviceRuntime::new_in_memory();
    rt.register_adapter(Arc::new(LocalDesktopAdapter::new(Arc::clone(&fake) as _)));
    rt.refresh_all(CancellationToken::new()).await;

    let cancel = CancellationToken::new();
    let svc = DeviceIpcServer::new(endpoint, Arc::clone(&rt), cancel.clone())
        .with_host_control_token(host_token);
    let task = svc.spawn().unwrap();

    let snap0 = rt.snapshot(&CatalogScope::default());
    let binding0 = rt.current_binding("local:primary").unwrap();
    println!(
        "{}",
        serde_json::json!({
            "ready": true,
            "pid": std::process::id(),
            "runtime_instance": snap0.runtime_instance.to_string(),
            "binding": binding0,
            "targets": snap0.records.iter().map(|r| r.key.clone()).collect::<Vec<_>>()
        })
    );
    io::stdout().flush().unwrap();

    let stdin = io::stdin();
    for line in stdin.lock().lines() {
        let cmd = match line {
            Ok(l) => l.trim().to_string(),
            Err(_) => break,
        };
        match cmd.as_str() {
            "state" => {
                let snap = rt.snapshot(&CatalogScope::default());
                let primary_rec = snap.records.iter().find(|r| r.key == "local:primary");
                println!(
                    "{}",
                    serde_json::json!({
                        "n": fake.recorded().len(),
                        "calls": fake.recorded(),
                        "held_buttons": fake.held_buttons(),
                        "held_keys": fake.held_keys(),
                        "subscribers_primary": rt.screen_hub().subscriber_count("local:primary"),
                        "subscribers_mon1": rt.screen_hub().subscriber_count("local:monitor-1"),
                        "obs_primary": rt.latest_writer_observation_id("local:primary"),
                        "latched": rt.arbiter().is_emergency_latched(),
                        "has_active_gesture": rt.arbiter().has_active_human_gesture(&PhysicalDomainKey::Local),
                        "selected": snap.selected,
                        "control_primary": primary_rec.map(|r| &r.control)
                    })
                );
                io::stdout().flush().unwrap();
            }
            "soft_takeover" => {
                let _ = rt
                    .takeover(
                        "local:primary",
                        ActorOrigin::Human,
                        ControlKind::Soft,
                        "human",
                        Some("human_soft_move".to_string()),
                    )
                    .await
                    .unwrap();
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "cmd": "soft_takeover" })
                );
                io::stdout().flush().unwrap();
            }
            "manual_lock" => {
                let _ = rt
                    .takeover(
                        "local:primary",
                        ActorOrigin::Human,
                        ControlKind::ManualLock,
                        "human",
                        Some("human_manual_lock".to_string()),
                    )
                    .await
                    .unwrap();
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "cmd": "manual_lock" })
                );
                io::stdout().flush().unwrap();
            }
            "enable_last_actor_wins" => {
                let st = rt.set_control_policy(
                    "local:primary",
                    ControlPolicy {
                        auto_yield: false,
                        deadband_px: 48,
                        last_actor_wins: true,
                    },
                );
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "cmd": "enable_last_actor_wins", "control": st })
                );
                io::stdout().flush().unwrap();
            }
            "release_takeover" => {
                let _ = rt
                    .release_takeover("local:primary", ActorOrigin::Human, None)
                    .await
                    .unwrap();
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "cmd": "release_takeover" })
                );
                io::stdout().flush().unwrap();
            }
            "estop" => {
                let _ = rt.emergency_stop("external_estop").await;
                println!("{}", serde_json::json!({ "ok": true, "cmd": "estop" }));
                io::stdout().flush().unwrap();
            }
            "unlatch" => {
                let _ = rt.clear_emergency_stop(ActorOrigin::Human).unwrap();
                println!("{}", serde_json::json!({ "ok": true, "cmd": "unlatch" }));
                io::stdout().flush().unwrap();
            }
            "preset_policy" => {
                let st = rt.set_control_policy(
                    "local:primary",
                    ControlPolicy {
                        auto_yield: true,
                        deadband_px: 81,
                        last_actor_wins: false,
                    },
                );
                println!(
                    "{}",
                    serde_json::json!({ "ok": true, "cmd": "preset_policy", "control": st })
                );
                io::stdout().flush().unwrap();
            }
            other if other.starts_with("consume_cred ") => {
                let rest = other.trim_start_matches("consume_cred ").trim();
                let (cred_ref, expected) = rest.split_once(' ').unwrap_or((rest, ""));
                match rt.consume_credential_ref(cred_ref) {
                    Ok(secret) => {
                        println!(
                            "{}",
                            serde_json::json!({
                                "ok": true,
                                "cmd": "consume_cred",
                                "matched": secret.as_str() == expected,
                                "len": secret.len()
                            })
                        );
                    }
                    Err(e) => {
                        println!(
                            "{}",
                            serde_json::json!({
                                "ok": false,
                                "cmd": "consume_cred",
                                "code": e.code(),
                                "message": e.to_string()
                            })
                        );
                    }
                }
                io::stdout().flush().unwrap();
            }
            "quit" | "" => break,
            _ => break,
        }
    }

    cancel.cancel();
    task.await.expect("IPC server task").expect("IPC server shutdown");
}
