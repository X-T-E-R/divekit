# DiveKit

**Pure open-source Rust cross-platform Computer Use action layer for Windows, macOS, and Linux.**

English | [简体中文](README.zh-CN.md)

`divekit` ([`https://github.com/X-T-E-R/divekit`](https://github.com/X-T-E-R/divekit)) is the standalone, clean-history open-source Computer Use SDK extracted from and powering [`kiki-dive`](https://github.com/X-T-E-R/kiki-dive). It provides low-level screen observation, native mouse/keyboard/touch execution, cross-platform accessibility trees, pixel/ROI pipelines, same-user local IPC, physical input-domain arbitration, multi-device drivers (local desktop, Android, UU Remote, PVE/VNC RFB, V42), a model-free desktop bridge (`divekit-bridge`), and C/UniFFI client bindings — with zero GUI application shells, AI model orchestrators, voice/TTS/ASR runtimes, browser automation stacks, or model weights.

---

## Quick Start

### 1. Embed the Minimal Action Core (`divekit-core`)

For hosts that already capture frames and inject input natively:

```toml
# Pure action kernel: inside DiveKit, depends only on divekit-contract + divekit-screen-wire
divekit-core = { git = "https://github.com/X-T-E-R/divekit", branch = "main", default-features = false }
# Optional: enable RGBA crop/resize/encoding helpers via divekit-frame
# divekit-core = { git = "https://github.com/X-T-E-R/divekit", branch = "main", default-features = false, features = ["pixels"] }
# Optional: compact 4-tool schema projection & argument mapping
divekit-tools = { git = "https://github.com/X-T-E-R/divekit", branch = "main", default-features = false }
```

### 2. Multi-Device Runtime (`divekit-devices`)

```toml
# Local desktop + versioned device IPC (default)
divekit-devices = { git = "https://github.com/X-T-E-R/divekit", branch = "main" }

# Or IPC-only client without pulling local desktop drivers:
# divekit-devices = { git = "https://github.com/X-T-E-R/divekit", branch = "main", default-features = false, features = ["ipc", "tools"] }

# Or full multi-device runtime (desktop + ipc + uu-window + rfb + v42-cli + android; MSRV 1.90 for android):
# divekit-devices = { git = "https://github.com/X-T-E-R/divekit", branch = "main", features = ["all-devices"] }
```

### 3. Build & Verify Locally

```sh
git clone https://github.com/X-T-E-R/divekit.git
cd divekit

# Root 17-member workspace check
cargo check --locked --workspace

# Standalone model-free desktop bridge (JSON-RPC rust-cua-bridge-v1 + stdio MCP)
cargo build --locked -p divekit-bridge --no-default-features
cargo test --locked -p divekit-bridge --test bridge_kiki --test ipc_mode --test mcp_mode

# WASM wire protocol compatibility
cargo check --locked -p divekit-screen-wire --target wasm32-unknown-unknown

# Independent C ABI / UniFFI client bindings workspace (locked build requires Rust 1.91+ due to cargo-platform 0.3.3)
cargo run --locked --manifest-path bindings/Cargo.toml -p divekit-driver-bindgen --bin divekit-driver-abi-header -- --check
cargo test --locked --manifest-path bindings/Cargo.toml -p divekit-driver-sdk --test ipc_roundtrip

# Offline Android input probe verifier self-test
python tools/android-input-probe/probe_verify.py --self-test
```

For the Kiki desktop plugin (`integrations/kiki-cua/`), the repository E2E suite auto-discovers `target/{release,debug}/divekit-bridge` (or `divekit-bridge.exe` on Windows) when built into the default `target/` directory:

```sh
# Repo-local E2E with default target/ auto-discovery (Unix & Windows)
node --test tests/wu-1.2/kiki_bridge_e2e.test.mjs
```

When using a custom `CARGO_TARGET_DIR` or running the plugin in `auto` mode (which requires an explicit `binaryPath` or environment variable pointing to an existing executable file, otherwise falling back to the legacy driver), set `DIVEKIT_BRIDGE_BIN` (legacy `RUSTCUA_KIKI_BRIDGE_BIN` is also supported as fallback) to the actual compiled binary path, including `.exe` on Windows:

```sh
# Linux / macOS
DIVEKIT_BRIDGE_BIN=./target/debug/divekit-bridge node --test tests/wu-1.2/kiki_bridge_e2e.test.mjs
```

```powershell
# Windows (PowerShell; replace .\target\debug\divekit-bridge.exe with <CARGO_TARGET_DIR>\debug\divekit-bridge.exe if customized)
$env:DIVEKIT_BRIDGE_BIN = ".\target\debug\divekit-bridge.exe"
node --test tests/wu-1.2/kiki_bridge_e2e.test.mjs
```

---

## Architecture & Workspace Layout

### Root Cargo Workspace (17 members, virtual workspace, `resolver = "2"`)

| Layer | Crate | Path | Version | MSRV | License | Responsibility & Key Features |
| --- | --- | --- | --- | --- | --- | --- |
| **Protocol & Wire** | `divekit-contract` | `crates/divekit-contract` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Shared geometry/coords (`coords`), physical domain arbiter (`arbiter`), atomic file/lock primitives (`atomic_file`), config/AX/feedback DTOs, E1 IPC v2 (`desktop-direct` optional) |
| **Protocol & Wire** | `divekit-screen-wire` | `crates/divekit-screen-wire` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | `Binding`, `TargetGeometry`, and 32-byte Big-Endian `dive.screen.v2` wire framing; zero Tokio/OS deps, compiles to `wasm32-unknown-unknown` |
| **Accessibility** | `divekit-a11y` | `crates/divekit-a11y` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Cross-platform AX facade, saved-ref landing & approval continuity (`resolve`), Win32 UIA bridge |
| **Accessibility** | `xa11y-core`, `xa11y-windows`, `xa11y-macos`, `xa11y-linux` | `crates/divekit-a11y/xa11y-*` | `0.16.4` | `1.88` | `MIT` | Adapted upstream `xa11y` accessibility backends (4 crates, lockstep `=0.16.4`; includes IAccessible2 IDL terms in `crates/divekit-a11y/xa11y-windows/IA2-LICENSE`) |
| **Pixels & Transport** | `divekit-frame` | `crates/divekit-frame` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Single-source `Observation`, source frame pool, ROI crop/resize, PNG/JPEG encoding, grid/badge overlays (`wic-jpeg` optional on Windows) |
| **Pixels & Transport** | `divekit-local-ipc` | `crates/divekit-local-ipc` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Same-user Windows Named Pipe (SID-verified) and Unix domain socket (`0700` / peer UID) transport, u32 BE MessagePack framing, E1 `CoreLocalIpcClient` (`desktop-direct` optional) |
| **Local Desktop** | `divekit-desktop` | `crates/divekit-desktop` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Win32, macOS (`ScreenCaptureKit`/Quartz), Linux X11, and optional Linux `wayland` capture/input drivers; `FakeDesktop`; `Authority`, `PhysicalInputTracker`, `CoreControlHandle`, `desktop_ops` (`desktop-direct`, `e1-server`, `wic-jpeg`, `wayland`, `win32-overlay`) |
| **Embedded Core** | `divekit-core` | `crates/divekit-core` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Minimal embeddable single-target execution kernel (`Session::observe` -> `Shot`, `Session::act(&Shot, ...)` -> receipt + optional post-action frame), capture commit history, call ledger, and preflight (`--no-default-features` pulls only `divekit-contract` + `divekit-screen-wire`; `pixels` adds `divekit-frame`) |
| **Tool Projection** | `divekit-tools` | `crates/divekit-tools` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Compact 4-device-tool schema projection (`compact_device_four_tool_projection`, `ToolSurface`) and coordinate/zoom argument resolution without starting any service |
| **Device Drivers** | `divekit-devices-android` | `crates/divekit-devices-android` | `0.1.0` | **`1.90`** | `MIT OR Apache-2.0` | Android ADB client, `scrcpy-server` v4.0 protocol & asset manifest, optional `openh264-decode` (`adb`, `scrcpy-v4`, `openh264-decode`) |
| **Device Drivers** | `divekit-devices-remote` | `crates/divekit-devices-remote` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Native remote desktop adapters: NetEase UU window bridge (`uu-window`, pulls `divekit-desktop`), PVE/VNC RFB (`rfb`), V42 CLI bridge (`v42-cli`); enabling `rfb` or `v42-cli` alone does not pull `divekit-desktop` |
| **Device Runtime** | `divekit-devices` | `crates/divekit-devices` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Unified multi-device catalog, physical input-domain arbitration, `dive.screen.v2` streaming hub, versioned device IPC (`v1`), and pluggable device adapters (see Feature Matrix below) |
| **Desktop Bridge** | `divekit-bridge` | `crates/divekit-bridge` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Standalone model-free local desktop bridge (`divekit-bridge` binary; `rust-cua-bridge-v1` + stdio MCP exposing 2 desktop + 3 session tools) supporting embedded and E1 IPC modes |
| **Test Utilities** | `divekit-testkit` | `tools/divekit-testkit` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Verification harness and desktop/a11y/frame test utilities |

### Excluded Nested Workspaces & Non-Cargo Components

| Directory | Kind | Responsibility |
| --- | --- | --- |
| `bindings/` | Independent Cargo workspace (`bindings/Cargo.lock`; locked build requires Rust `1.91+`) | `divekit-driver-sdk` (IPC-only C ABI `cdylib` + UniFFI client over `divekit-local-ipc`, zero desktop write driver) and `divekit-driver-bindgen` (`cbindgen` header verifier `divekit-driver-abi-header` for `bindings/include/divekit_driver_abi.h` + UniFFI binding generator), plus C11 consumer smoke test. Although `bindings/Cargo.toml` declares `rust-version = "1.89"`, its independently locked `cargo-platform 0.3.3` requires Rust `1.91+` (root workspace MSRV remains `1.89`, `1.90` with `android`). |
| `integrations/kiki-cua/` | Node.js / ESM Kiki plugin (`MIT`) | 4-tool Kiki desktop plugin (`cua_targets`, `cua_observe`, `cua_act`, `cua_windows`) wired to `divekit-bridge` (`DIVEKIT_BRIDGE_BIN`, fallback `RUSTCUA_KIKI_BRIDGE_BIN`), plus end-to-end tests in `tests/wu-1.2/kiki_bridge_e2e.test.mjs` |
| `tools/android-input-probe/` | Source-only Android test fixture | Foreground receiver Activity (`AndroidManifest.xml`, `InputProbeActivity.java`, `build.sh`) and stdlib Python verifier (`probe_verify.py --self-test`) for Android touch/text/pressure verification; **no compiled APK or signing keys are distributed** |
| `tests/wu-3.1/` | Independent Cargo workspace (`tests/wu-3.1/Cargo.toml`) | Cross-platform X11/Wayland/macOS platform-logic test harness (`wu-3-1-tests`, `publish = false`) |

---

## `divekit-devices` Feature Matrix

| Feature Set | Pulled SDK Crates & Drivers | Typical Consumer |
| --- | --- | --- |
| `--no-default-features` | `divekit-contract`, `divekit-screen-wire`, `divekit-core` (catalog, arbiter, screen v2 core only) | Minimal pure-Rust catalog/arbiter consumer |
| `--no-default-features --features ipc,tools` | + `divekit-local-ipc`, `divekit-frame`, `divekit-tools` (no `divekit-desktop`) | IPC client attaching to an existing device host |
| `default` (`desktop`, `ipc`) | Local desktop adapter + versioned device IPC server/client + tools + pixel pipeline | Local desktop host |
| `uu-window` | + `divekit-desktop`, `divekit-devices-remote/uu-window`, `pixel-pipeline` | NetEase UU Remote local window bridge |
| `rfb` | + `divekit-devices-remote/rfb`, `pixel-pipeline` (omits `divekit-desktop` when combined with `default-features = false`) | Proxmox VE / VNC remote desktop |
| `v42-cli` | + `divekit-devices-remote/v42-cli`, `pixel-pipeline` (omits `divekit-desktop` when combined with `default-features = false`) | External V42 CLI remote desktop |
| `android` | + `divekit-devices-android` (`adb`, `scrcpy-v4`, `openh264-decode`), `pixel-pipeline` (**MSRV 1.90**) | Physical Android phones over ADB + `scrcpy-server` v4.0 |
| `all-devices` | `desktop`, `ipc`, `uu-window`, `rfb`, `v42-cli`, `android` | Full multi-device runtime (e.g. [`kiki-dive`](https://github.com/X-T-E-R/kiki-dive)) |
| `wic-jpeg` | Windows WIC JPEG acceleration with software fallback | Optional Windows fast JPEG encoding |

> **Note:** Because `default` includes `desktop` and `ipc`, enabling `rfb` or `v42-cli` alone without pulling `divekit-desktop` requires `default-features = false` (e.g., `--no-default-features --features rfb` or `--no-default-features --features v42-cli`).

---

## Four License Boundaries

Full provenance, pinned upstream commits, and local modifications are recorded in [`THIRD_PARTY_MANIFEST.md`](THIRD_PARTY_MANIFEST.md) and [`NOTICE`](NOTICE); license texts live in [`THIRD_PARTY_LICENSES/`](THIRD_PARTY_LICENSES/) or beside each component.

1. **Original DiveKit SDK Code (`MIT OR Apache-2.0`)**: All 13 root `divekit-*` crates, both `bindings/crates/divekit-driver-*` crates, `tests/wu-3.1/`, and `tools/android-input-probe/` are dual-licensed under [`LICENSE-MIT`](LICENSE-MIT) or [`LICENSE-APACHE`](LICENSE-APACHE), including the `DeskDive` `0.4.1` fork base (`MIT OR Apache-2.0`).
2. **Upstream Accessibility & Adapted Permissive Components (`MIT` / `Apache-2.0` / `BSD-3-Clause`)**:
   - `xa11y-core`, `xa11y-windows`, `xa11y-macos`, `xa11y-linux` (`crates/divekit-a11y/xa11y-*`, lockstep `=0.16.4`): `MIT` (`crates/divekit-a11y/LICENSE-xa11y`), plus IAccessible2 IDL `BSD-3-Clause` (`crates/divekit-a11y/xa11y-windows/IA2-LICENSE`).
   - `integrations/kiki-cua/` and adapted UU/IPC harness portions: `MIT` (`integrations/kiki-cua/LICENSE`, `THIRD_PARTY_LICENSES/Kiki-MIT.txt`).
   - Adapted source from `agent-desktop` (`Apache-2.0`), `Cua` MIT subsets (`MIT`), `computer-use-linux` (`MIT`), `IronRDP` (`MIT` option), `arcbox` (`MIT` option), and `DeskVNC` (`MIT` option).
3. **Bundled Android Asset, Optional Native Codec & crates.io Dependencies (`Apache-2.0` / `BSD` / `MIT` / `IJG`)**:
   - Unmodified `crates/divekit-devices-android/assets/scrcpy-server-v4.0.jar` (`Genymobile/scrcpy` `v4.0`, SHA-256 `84924bd564a1eb6089c872c7521f968058977f91f5ff02514a8c74aff3210f3a`): `Apache-2.0` (`crates/divekit-devices-android/assets/scrcpy-server-LICENSE`, `THIRD_PARTY_LICENSES/scrcpy-server-LICENSE.txt`).
   - Optional `openh264` / `openh264-sys2` (only when `openh264-decode` or `divekit-devices/android` is enabled): `BSD-2-Clause` (`THIRD_PARTY_LICENSES/OpenH264-BSD-2-Clause.txt`).
   - Notable crates.io dependencies: `tiny-skia` (`BSD-3-Clause`), `zbus` / `zocket` (`MIT`), `r-efi` (`MIT OR Apache-2.0 OR LGPL-2.1-or-later`, used under `MIT`/`Apache-2.0`), `jpeg-encoder` (`(MIT OR Apache-2.0) AND IJG`).
   - External user-installed CLIs (`adb`, NetEase UU GameViewer / `uuyc-cli`, `v42` CLI) are not bundled.
4. **Excluded Nested `bindings/` Workspace Only (`MPL-2.0` file-level weak copyleft)**:
   - `uniffi` `0.32.2` and `cbindgen` `0.29.4` are confined strictly to the excluded `bindings/` workspace (`bindings/Cargo.lock`) and are never pulled by the 17-member root Cargo workspace.

---

## Platform Verification Scope

| Platform | Verification Status | Honest Boundary |
| --- | --- | --- |
| **Windows x64** | **Tested end-to-end (offline)** | Workspace checks, `divekit-core` / `divekit-tools` / `divekit-devices` 8-feature matrix & unit suites, Win32 `crates/divekit-desktop/src/desktop/win32/plan.rs` byte-identical to upstream donor, `divekit-bridge` embedded/IPC/MCP tests, `bindings/` C11 compile + Named Pipe roundtrip + `divekit-driver-abi-header --check`, `integrations/kiki-cua` JS E2E, and `tools/android-input-probe/probe_verify.py --self-test` all pass offline with zero GUI popups or physical input injection. Physical desktop GUI, real Android hardware, and live remote servers require explicit opt-in host runs. |
| **Linux (X11 / Wayland)** | **Cross-compilation & pure-logic checked** | `divekit-screen-wire` checked for `wasm32-unknown-unknown`; Linux X11/Wayland pure-logic suites verified. Live X11/Wayland compositor capture/input and Unix domain socket runtime paths require a Linux host. |
| **macOS** | **Platform-independent logic checked** | Pure Rust macOS logic harnesses verified; Objective-C bridge compilation (`ScreenCaptureKit` weak link) and final macOS binary linking must be completed on a macOS host. |
