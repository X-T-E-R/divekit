# DiveKit Third-Party Provenance Manifest

Inventory of all third-party source adaptations, bundled binaries, and notable license-bearing dependencies present in [`divekit`](https://github.com/X-T-E-R/divekit).

- **Own SDK code**: `MIT OR Apache-2.0` (`LICENSE-MIT`, `LICENSE-APACHE`).
- **Companion product repository**: [`kiki-dive`](https://github.com/X-T-E-R/kiki-dive).
- **Scope discipline**: Only components actually present in `divekit` are listed here. Product applications, AI orchestrators, voice runtimes, browser automation stacks, and model packs live in the separate product repository and are not included in this repository.

## Incorporated Source & Asset Provenance

| Component | Upstream Repository | Pinned Commit / Version | License | Target Path in `divekit` | Delivery Form | Modifications / Notes |
| --- | --- | --- | --- | --- | --- | --- |
| **DeskDive** (fork base) | `https://github.com/lymvista/DeskDive` | `83eb2ae4b345e237af459d67cc2fa426b4d9b6b4` (`0.4.1`) | `MIT OR Apache-2.0` (`LICENSE-MIT`, `LICENSE-APACHE`, `NOTICE`) | `crates/divekit-contract`, `crates/divekit-frame`, `crates/divekit-local-ipc`, `crates/divekit-desktop`, `tools/divekit-testkit` | Workspace crates | Split monolithic capture/input/control/frame/IPC modules into standalone SDK crates; shared `Observation` ownership in `divekit-frame`; borrowed RGBA entrypoints; explicit motion/hover hooks; Win32 `crates/divekit-desktop/src/desktop/win32/plan.rs` preserved byte-for-byte. |
| **xa11y** (`xa11y-core`, `xa11y-windows`, `xa11y-macos`, `xa11y-linux`) | `https://github.com/xa11y/xa11y` | `1d834b4f421bcc25d6fa1bf39f0c255d3d00612c` (`=0.16.4`) | `MIT` (`crates/divekit-a11y/LICENSE-xa11y`); IAccessible2 IDL `BSD-3-Clause` (`crates/divekit-a11y/xa11y-windows/IA2-LICENSE`) | `crates/divekit-a11y/xa11y-core`, `crates/divekit-a11y/xa11y-windows`, `crates/divekit-a11y/xa11y-macos`, `crates/divekit-a11y/xa11y-linux` | Workspace path crates | Lockstep `=0.16.4` import with Win32 UIA focus/timeout/UIPI preflight and host window handle adaptations. |
| **agent-desktop** | `https://github.com/vercel-labs/agent-desktop` | `5cea3a7d4a06193191602e34b11f61e2d70ddbd6` (`1.4.1`) | `Apache-2.0` (`THIRD_PARTY_LICENSES/agent-desktop-Apache-2.0.txt`) | `crates/divekit-a11y/src/resolve.rs`, `crates/divekit-a11y/xa11y-windows`, `crates/divekit-desktop/src/desktop/win32/actions`, `crates/divekit-desktop/src/desktop/macos/background_keyboard.rs` | Adapted source | Saved ref resolution, UIA initialization, Win32 delivery chain, and macOS background keyboard chunking/re-verification. |
| **Cua** (selected MIT subsets only) | `https://github.com/trycua/cua` | `b3a4fcebd8f089a362d06e4df4e1a5db95491189` (`0.79.1`) | `MIT` (`THIRD_PARTY_LICENSES/cua-MIT.txt`) | `crates/divekit-desktop/src/desktop/win32`, `crates/divekit-desktop/src/desktop/macos/window_scope.rs`, `bindings/crates/divekit-driver-sdk`, `bindings/crates/divekit-driver-bindgen` | Adapted source | WGC/DXGI & macOS `window_scope.rs` patterns; IPC-only C ABI & UniFFI shell patterns in `bindings/` (local transport deduplicated onto `divekit-local-ipc`). Non-MIT upstream subcomponents are excluded. |
| **computer-use-linux** | `https://github.com/avifenesh/computer-use-linux` | `56785f203097bc0b143a96b6e45fdfe516bee5f7` | `MIT` (`THIRD_PARTY_LICENSES/computer-use-linux-MIT.txt`) | `crates/divekit-desktop/src/desktop/wayland/remote_desktop.rs`, `crates/divekit-desktop/src/desktop/x11/text_verify.rs` | Adapted source | Wayland portal/EIS refusal handling and X11 AT-SPI text verification. |
| **IronRDP** | `https://github.com/Devolutions/IronRDP` | `6a9e1a89dfab7c339acda6d24518942b232b96c1` | `MIT` option (`MIT OR Apache-2.0`; `THIRD_PARTY_LICENSES/IronRDP-MIT.txt`) | `Cargo.toml`, `crates/divekit-local-ipc/src/windows.rs`, `crates/divekit-local-ipc/src/unix.rs` | Adapted patterns & lints | Named Pipe SDDL/DACL/SID checks and workspace safety lints. |
| **arcbox** | `https://github.com/arcboxlabs/arcbox` | `31419ccf96e624f9e40724c936c86147e1ca92bc` (`0.11.3`) | `MIT` option (`MIT OR Apache-2.0`; `THIRD_PARTY_LICENSES/arcbox-MIT.txt`) | `Cargo.toml` | Adapted lints | System-code Clippy lint configuration. |
| **Kiki plugins** (`kiki-cua`, UU topology, IPC harness origin) | `https://github.com/X-T-E-R/kiki-plugins` | `ec699e7d24169e076d6a618eb274fc58deb8fdd7` (`kiki-cua` `0.1.9`) | `MIT` (`integrations/kiki-cua/LICENSE`, `THIRD_PARTY_LICENSES/Kiki-MIT.txt`) | `integrations/kiki-cua`, `crates/divekit-devices-remote/src/uu`, `crates/divekit-devices/examples/ipc_test_harness.rs`, `tests/wu-1.2/kiki_bridge_e2e.test.mjs` | Plugin + adapted source | Desktop 4-tool Kiki plugin wired to `divekit-bridge`; UU window topology and cross-language IPC harness. |
| **DeskVNC** | `https://github.com/psmux/DeskVNC` | `vnc-core` / `remote-pixel` adaptation | `MIT` option (`THIRD_PARTY_LICENSES/DeskVNC-MIT.txt`) | `crates/divekit-devices-remote/src/rfb/vnc_core` | Adapted source | Headless RFB protocol core without upstream GUI. |
| **scrcpy-server v4.0** | `https://github.com/Genymobile/scrcpy/tree/v4.0` | `v4.0` (`SHA-256: 84924bd564a1eb6089c872c7521f968058977f91f5ff02514a8c74aff3210f3a`) | `Apache-2.0` (`crates/divekit-devices-android/assets/scrcpy-server-LICENSE`, `THIRD_PARTY_LICENSES/scrcpy-server-LICENSE.txt`) | `crates/divekit-devices-android/assets/scrcpy-server-v4.0.jar` | Unmodified upstream server JAR | Verified against `crates/divekit-devices-android/assets/manifest.json`; staged by downstream packagers from locked Cargo metadata. |
| **OpenH264** | `https://github.com/cisco/openh264` | `openh264` / `openh264-sys2` `0.9.10` | `BSD-2-Clause` (`THIRD_PARTY_LICENSES/OpenH264-BSD-2-Clause.txt`) | Optional crates.io dependency of `crates/divekit-devices-android` (`openh264-decode`) | Optional native H.264 decoder crate | Compiled only when `openh264-decode` (or `divekit-devices/android`) is enabled. |

## Notable Transitive Crate License Selections

- **`r-efi` `7.2.0`** (`MIT OR Apache-2.0 OR LGPL-2.1-or-later`): `divekit` elects the `Apache-2.0` / `MIT` option.
- **`tiny-skia` `0.12.0` / `tiny-skia-path` `0.12.0`**: `BSD-3-Clause` (`THIRD_PARTY_LICENSES/tiny-skia-BSD-3-Clause.txt`).
- **`zbus` `6.x` / `zocket`**: `MIT` (`THIRD_PARTY_LICENSES/zbus-MIT.txt`, `THIRD_PARTY_LICENSES/zocket-MIT.txt`).
- **`jpeg-encoder` `0.7.1`**: `(MIT OR Apache-2.0) AND IJG`.
- **`bindings/` workspace only (`uniffi` `0.32.2` crate family and `cbindgen` `0.29.4`)**: `MPL-2.0` (file-level weak copyleft; not pulled by the root 17-member Cargo workspace).
- **`tests/wu-3.1` (`wu-3-1-tests` `0.1.0`)**: unpublished internal test crate (`publish = false`) under the repository's `MIT OR Apache-2.0` license.

## External Programs (Not Bundled)

`adb`, NetEase UU GameViewer / `uuyc-cli`, and `v42` CLI are external user-installed executables invoked over process/CLI boundaries when explicitly configured; none of their binaries or source code are bundled in `divekit`.
