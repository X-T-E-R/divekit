# DiveKit

**纯开源 Rust 跨平台 Computer Use 操作层底座，面向 Windows、macOS 与 Linux。**

[English](README.md) | 简体中文

`divekit`（[`https://github.com/X-T-E-R/divekit`](https://github.com/X-T-E-R/divekit)）是从上层桌面产品 [`kiki-dive`](https://github.com/X-T-E-R/kiki-dive) 拆出的独立、干净单根历史开源 SDK 仓库，专注承载底层屏幕观察、原生键鼠/触控执行、跨平台无障碍树（AX）、像素与 ROI 管线、同用户本机安全 IPC、物理输入域仲裁、多设备驱动运行时（本机桌面、Android、网易 UU 远程、PVE/VNC RFB、V42）、无模型桌面桥（`divekit-bridge`）与 C/UniFFI 客户端绑定——不包含 GUI 应用壳、AI 模型编排器、语音/TTS/ASR 运行时、浏览器自动化栈或模型权重。

---

## 快速上手

### 1. 极简薄内嵌动作核（`divekit-core`）

适合自身已掌握原生采图与输入注入能力的宿主：

```toml
# 纯动作执行核：仓内仅依赖 divekit-contract + divekit-screen-wire
divekit-core = { git = "https://github.com/X-T-E-R/divekit", branch = "main", default-features = false }
# 可选：打开 pixels 引入 divekit-frame 提供 RGBA 裁切/缩放/编码辅助
# divekit-core = { git = "https://github.com/X-T-E-R/divekit", branch = "main", default-features = false, features = ["pixels"] }
# 可选：紧凑 4 设备工具 schema 投影与参数换算
divekit-tools = { git = "https://github.com/X-T-E-R/divekit", branch = "main", default-features = false }
```

### 2. 多设备运行时（`divekit-devices`）

```toml
# 本机桌面 + 版本化设备 IPC（默认特性）
divekit-devices = { git = "https://github.com/X-T-E-R/divekit", branch = "main" }

# 纯 IPC 客户端（不拉入本机桌面驱动）：
# divekit-devices = { git = "https://github.com/X-T-E-R/divekit", branch = "main", default-features = false, features = ["ipc", "tools"] }

# 全设备运行时（desktop + ipc + uu-window + rfb + v42-cli + android；启用 android 需 MSRV 1.90）：
# divekit-devices = { git = "https://github.com/X-T-E-R/divekit", branch = "main", features = ["all-devices"] }
```

### 3. 本地编译与验证

```sh
git clone https://github.com/X-T-E-R/divekit.git
cd divekit

# 根工作区 17 个成员全量检查
cargo check --locked --workspace

# 独立无模型本机桌面桥（rust-cua-bridge-v1 + stdio MCP）
cargo build --locked -p divekit-bridge --no-default-features
cargo test --locked -p divekit-bridge --test bridge_kiki --test ipc_mode --test mcp_mode

# 校验 dive.screen.v2 线型 WASM 编译
cargo check --locked -p divekit-screen-wire --target wasm32-unknown-unknown

# 独立 C ABI / UniFFI 客户端工作区校验（独立锁定的 cargo-platform 0.3.3 实际要求 Rust 1.91+）
cargo run --locked --manifest-path bindings/Cargo.toml -p divekit-driver-bindgen --bin divekit-driver-abi-header -- --check
cargo test --locked --manifest-path bindings/Cargo.toml -p divekit-driver-sdk --test ipc_roundtrip

# 运行 Android 接收端探针核验脚本自测（纯标准库、不连真机）
python tools/android-input-probe/probe_verify.py --self-test
```

对接 Kiki 桌面插件（`integrations/kiki-cua/`）时，若 `divekit-bridge` 构建在默认 `target/` 目录下，仓内端到端测试会自动发现 `target/{release,debug}/divekit-bridge`（Windows 下为 `divekit-bridge.exe`）：

```sh
# 默认 target/ 自动发现（Unix 与 Windows 通用）
node --test tests/wu-1.2/kiki_bridge_e2e.test.mjs
```

若自定义了 `CARGO_TARGET_DIR`，或在插件 `auto` 模式下运行（`auto` 模式仅认显式 `binaryPath` 或环境变量指向的现有可执行文件，未配置或路径无效时回退旧驱动），须将 `DIVEKIT_BRIDGE_BIN`（向后兼容 `RUSTCUA_KIKI_BRIDGE_BIN`）设为实际编译产物路径，Windows 下需带 `.exe` 后缀：

```sh
# Linux / macOS
DIVEKIT_BRIDGE_BIN=./target/debug/divekit-bridge node --test tests/wu-1.2/kiki_bridge_e2e.test.mjs
```

```powershell
# Windows（PowerShell；如自定义了 CARGO_TARGET_DIR，请改为 <CARGO_TARGET_DIR>\debug\divekit-bridge.exe）
$env:DIVEKIT_BRIDGE_BIN = ".\target\debug\divekit-bridge.exe"
node --test tests/wu-1.2/kiki_bridge_e2e.test.mjs
```

---

## 架构分层与工作区布局

### 根 Cargo Workspace（17 个成员，虚拟 workspace，`resolver = "2"`）

| 分层 | Crate | 路径 | 版本 | MSRV | 许可 | 职责与关键特性 |
| --- | --- | --- | --- | --- | --- | --- |
| **协议与线型** | `divekit-contract` | `crates/divekit-contract` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 坐标/几何换算（`coords`）、物理域仲裁（`arbiter`）、原子文件与锁原语（`atomic_file`）、通用配置/AX/反馈 DTO、E1 IPC v2（可选 `desktop-direct`） |
| **协议与线型** | `divekit-screen-wire` | `crates/divekit-screen-wire` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | `Binding`、`TargetGeometry` 与 32 字节大端 `dive.screen.v2` 流式帧头；零 Tokio/OS 依赖，支持 `wasm32-unknown-unknown` |
| **无障碍树** | `divekit-a11y` | `crates/divekit-a11y` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 跨平台 AX 外观、引用落点与授权连续性（`resolve`）、Win32 UIA 桥 |
| **无障碍树** | `xa11y-core`、`xa11y-windows`、`xa11y-macos`、`xa11y-linux` | `crates/divekit-a11y/xa11y-*` | `0.16.4` | `1.88` | `MIT` | 适配自上游 `xa11y` 的四平台无障碍后端（锁步 `=0.16.4`；`crates/divekit-a11y/xa11y-windows/IA2-LICENSE` 含 IAccessible2 IDL 条款） |
| **像素与传输** | `divekit-frame` | `crates/divekit-frame` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 唯一 `Observation`、源帧池、ROI 裁切与缩放、PNG/JPEG 编解码、网格/编号叠加（Windows 可选 `wic-jpeg`） |
| **像素与传输** | `divekit-local-ipc` | `crates/divekit-local-ipc` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 同用户 Windows Named Pipe（SID 校验）与 Unix domain socket（`0700` / peer UID）传输、u32 大端 MessagePack 帧、E1 `CoreLocalIpcClient`（可选 `desktop-direct`） |
| **本机桌面** | `divekit-desktop` | `crates/divekit-desktop` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | Win32、macOS（`ScreenCaptureKit`/Quartz）、Linux X11 与可选 Linux `wayland` 采图/输入驱动；`FakeDesktop`；`Authority`、`PhysicalInputTracker`、`CoreControlHandle`、`desktop_ops`（`desktop-direct`、`e1-server`、`wic-jpeg`、`wayland`、`win32-overlay`） |
| **极简内嵌核** | `divekit-core` | `crates/divekit-core` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 极简薄内嵌单目标执行核（`Session::observe` -> `Shot`、`Session::act(&Shot, ...)` -> 回执 + 可选后帧）、采集提交账、调用去重与整批预检（`--no-default-features` 仓内仅依赖 `divekit-contract` + `divekit-screen-wire`；开启 `pixels` 加 `divekit-frame`） |
| **工具投影** | `divekit-tools` | `crates/divekit-tools` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 紧凑 4 设备工具 schema 投影（`compact_device_four_tool_projection`、`ToolSurface`）与坐标/缩放参数映射，不启动任何后台服务 |
| **设备驱动** | `divekit-devices-android` | `crates/divekit-devices-android` | `0.1.0` | **`1.90`** | `MIT OR Apache-2.0` | Android ADB 客户端、`scrcpy-server` v4.0 协议与资源清单、可选 `openh264-decode`（`adb`、`scrcpy-v4`、`openh264-decode`） |
| **设备驱动** | `divekit-devices-remote` | `crates/divekit-devices-remote` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 原生远端桌面驱动：网易 UU 窗口桥（`uu-window`，拉入 `divekit-desktop`）、PVE/VNC RFB（`rfb`）、V42 CLI 桥（`v42-cli`）；单开 `rfb` 或 `v42-cli` 不拉入 `divekit-desktop` |
| **设备运行时** | `divekit-devices` | `crates/divekit-devices` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 统一多设备目录、物理输入域仲裁、`dive.screen.v2` 订阅流、版本化设备 IPC（`v1`）与可插拔设备适配器（见下方 Feature 矩阵） |
| **本机桌面桥** | `divekit-bridge` | `crates/divekit-bridge` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 无模型本机桌面桥（`divekit-bridge` 二进制；`rust-cua-bridge-v1` 与 stdio MCP，暴露 2 桌面 + 3 会话工具），支持嵌入式与 E1 IPC 双模式 |
| **测试工具** | `divekit-testkit` | `tools/divekit-testkit` | `0.1.0` | `1.89` | `MIT OR Apache-2.0` | 桌面/无障碍/帧校验测试工具库与验证夹具 |

### 独立嵌套 Workspace（根 `exclude`）与非 Cargo 组件

| 目录 | 形态 | 职责 |
| --- | --- | --- |
| `bindings/` | 独立 Cargo workspace（自有 `bindings/Cargo.lock`；锁定构建需 Rust `1.91+`） | `divekit-driver-sdk`（纯 IPC 客户端 C ABI `cdylib` + UniFFI 壳层，复用 `divekit-local-ipc`，零本机写驱动）与 `divekit-driver-bindgen`（`divekit-driver-abi-header` 校验 `bindings/include/divekit_driver_abi.h` 与生成 UniFFI 绑定），附 C11 消费者冒烟测试。注：`bindings/Cargo.toml` 继承 `rust-version = "1.89"`，但独立锁定的 `cargo-platform 0.3.3` 实际要求 Rust `1.91+`（不影响根工作区 `1.89` / `android` `1.90` 的 MSRV）。 |
| `integrations/kiki-cua/` | Node.js / ESM Kiki 插件（`MIT`） | 4 工具本机桌面插件（`cua_targets`、`cua_observe`、`cua_act`、`cua_windows`），对接 `divekit-bridge`（优先 `DIVEKIT_BRIDGE_BIN`，向后兼容 `RUSTCUA_KIKI_BRIDGE_BIN`），附 `tests/wu-1.2/kiki_bridge_e2e.test.mjs` |
| `tools/android-input-probe/` | 仅源码 Android 接收端夹具 | 前台事件记录 Activity（`AndroidManifest.xml`、`InputProbeActivity.java`、`build.sh`）与标准库 Python 核验脚本（`probe_verify.py --self-test`）；**不随仓分发已编译 APK 或签名密钥** |
| `tests/wu-3.1/` | 独立 Cargo workspace（`tests/wu-3.1/Cargo.toml`） | 跨平台 X11 / Wayland / macOS 独立逻辑测试夹具（`wu-3-1-tests`，`publish = false`） |

---

## `divekit-devices` 分设备 Feature 矩阵

| Feature 组合 | 实际启用的 SDK 包与驱动 | 典型调用方 |
| --- | --- | --- |
| `--no-default-features` | `divekit-contract`、`divekit-screen-wire`、`divekit-core`（仅目录、仲裁与 screen v2 核） | 最小纯 Rust 目录/仲裁消费者 |
| `--no-default-features --features ipc,tools` | + `divekit-local-ipc`、`divekit-frame`、`divekit-tools`（不带 `divekit-desktop`） | 连接既有设备宿主的纯 IPC 客户端 |
| `default`（`desktop`, `ipc`） | 本机桌面驱动 + 版本化设备 IPC 服务端/客户端 + 工具投影 + 像素管线 | 本机桌面宿主 |
| `uu-window` | + `divekit-desktop`、`divekit-devices-remote/uu-window`、`pixel-pipeline` | 网易 UU 远程本机窗口桥 |
| `rfb` | + `divekit-devices-remote/rfb`、`pixel-pipeline`（搭配 `default-features = false` 时不带 `divekit-desktop`） | Proxmox VE / VNC 远端桌面 |
| `v42-cli` | + `divekit-devices-remote/v42-cli`、`pixel-pipeline`（搭配 `default-features = false` 时不带 `divekit-desktop`） | 外部 V42 CLI 远端桌面 |
| `android` | + `divekit-devices-android`（`adb`、`scrcpy-v4`、`openh264-decode`）、`pixel-pipeline`（**MSRV 1.90**） | ADB + `scrcpy-server` v4.0 物理 Android 手机 |
| `all-devices` | `desktop`、`ipc`、`uu-window`、`rfb`、`v42-cli`、`android` | 全设备多端运行时（如 [`kiki-dive`](https://github.com/X-T-E-R/kiki-dive)） |
| `wic-jpeg` | Windows WIC JPEG 硬件/系统编码（失败自动回软件） | Windows 可选加速 |

> **注**：`default` 默认启用 `desktop` 与 `ipc`；若需独立启用 `rfb` 或 `v42-cli` 且不拉入 `divekit-desktop`，须同时关闭默认特性（如 `--no-default-features --features rfb` 或 `--no-default-features --features v42-cli`）。

---

## 四块许可边界

完整来源、固定上游提交与本地改动见 [`THIRD_PARTY_MANIFEST.md`](THIRD_PARTY_MANIFEST.md) 和 [`NOTICE`](NOTICE)，许可全文见 [`THIRD_PARTY_LICENSES/`](THIRD_PARTY_LICENSES/) 及对应组件目录：

1. **DiveKit 自有源码（`MIT OR Apache-2.0`）**：根工作区全部 13 个 `divekit-*` crate、`bindings/crates/divekit-driver-*` 2 个 crate、`tests/wu-3.1/` 与 `tools/android-input-probe/` 均以 [`LICENSE-MIT`](LICENSE-MIT) / [`LICENSE-APACHE`](LICENSE-APACHE) 双许可发布，含 `DeskDive` `0.4.1` 分叉基线（`MIT OR Apache-2.0`）。
2. **上游无障碍后端与宽松许可改编源码（`MIT` / `Apache-2.0` / `BSD-3-Clause`）**：
   - `xa11y-core`、`xa11y-windows`、`xa11y-macos`、`xa11y-linux`（`crates/divekit-a11y/xa11y-*`，锁步 `=0.16.4`）：`MIT`（`crates/divekit-a11y/LICENSE-xa11y`），含 IAccessible2 IDL `BSD-3-Clause`（`crates/divekit-a11y/xa11y-windows/IA2-LICENSE`）。
   - `integrations/kiki-cua/` 与 UU/IPC 夹具改编部分：`MIT`（`integrations/kiki-cua/LICENSE`、`THIRD_PARTY_LICENSES/Kiki-MIT.txt`）。
   - 改编自 `agent-desktop`（`Apache-2.0`）、`Cua` 所选 MIT 子集（`MIT`）、`computer-use-linux`（`MIT`）、`IronRDP`（选用 `MIT`）、`arcbox`（选用 `MIT`）与 `DeskVNC`（选用 `MIT`）。
3. **随仓 Android 资产、可选原生解码器与 crates.io 依赖（`Apache-2.0` / `BSD` / `MIT` / `IJG`）**：
   - 未修改原版 `crates/divekit-devices-android/assets/scrcpy-server-v4.0.jar`（`Genymobile/scrcpy` `v4.0`，SHA-256 `84924bd564a1eb6089c872c7521f968058977f91f5ff02514a8c74aff3210f3a`）：`Apache-2.0`（`crates/divekit-devices-android/assets/scrcpy-server-LICENSE`、`THIRD_PARTY_LICENSES/scrcpy-server-LICENSE.txt`）。
   - 可选 `openh264` / `openh264-sys2`（仅启用 `openh264-decode` 或 `divekit-devices/android` 时编译）：`BSD-2-Clause`（`THIRD_PARTY_LICENSES/OpenH264-BSD-2-Clause.txt`）。
   - 代表性 crates.io 依赖：`tiny-skia`（`BSD-3-Clause`）、`zbus`/`zocket`（`MIT`）、`r-efi`（`MIT OR Apache-2.0 OR LGPL-2.1-or-later`，本仓选用 `MIT`/`Apache-2.0`）、`jpeg-encoder`（`(MIT OR Apache-2.0) AND IJG`）。
   - 外部用户侧程序（`adb`、网易 UU GameViewer / `uuyc-cli`、`v42` CLI）不随仓打包。
4. **仅限独立 `bindings/` 工作区的文件级弱传染依赖（`MPL-2.0`）**：
   - `uniffi` `0.32.2` 与 `cbindgen` `0.29.4` 严格隔离于根工作区 `exclude` 的 `bindings/` 独立工作区（`bindings/Cargo.lock`），不会被根工作区 17 个成员拉入。

---

## 跨平台验收范围说明

| 平台 | 实测状态 | 边界说明 |
| --- | --- | --- |
| **Windows x64** | **已完成离线实测** | 根工作区编译、`divekit-core` / `divekit-tools` / `divekit-devices` 全部 8 组 feature 编译与契约回归、Win32 `crates/divekit-desktop/src/desktop/win32/plan.rs` 与上游供体逐字节一致、`divekit-bridge` 嵌入/IPC/MCP 回归、`bindings/` C11 实编与 Named Pipe 回环及 `divekit-driver-abi-header --check`、`integrations/kiki-cua` JS E2E、`tools/android-input-probe/probe_verify.py --self-test` 均在离线零弹窗零物理注入条件下通过；真实桌面 GUI、实体 Android 手机与在线远端宿主需在对应环境显式单跑。 |
| **Linux（X11 / Wayland）** | **已完成交叉编译与纯逻辑检查** | 已完成 `divekit-screen-wire` `wasm32-unknown-unknown` 检查与 Linux X11/Wayland 独立逻辑回归；真实 X11/Wayland 合成器采图输入与 Unix UDS 路径实跑需在 Linux 宿主执行。 |
| **macOS** | **已完成独立逻辑检查** | 已验证跨平台可运行的 macOS 纯逻辑回归；Objective-C 桥编译（`ScreenCaptureKit` 弱链接）与最终 macOS 二进制链接需在 macOS 宿主完成。 |
