use super::*;
use std::{
    cell::{Cell, OnceCell},
    ptr::{null, null_mut},
};
use windows_sys::Win32::{
    Foundation::{LPARAM, LRESULT, POINT, WAIT_FAILED, WPARAM},
    System::LibraryLoader::GetModuleHandleW,
    UI::WindowsAndMessaging::*,
};

/// Shared with the writer through `dwExtraInfo`.
pub const KIKI_SYNTHETIC_INPUT_TAG: usize = 0x4444_5645;

pub fn is_own_synthetic_tag(extra_info: usize) -> bool {
    extra_info == KIKI_SYNTHETIC_INPUT_TAG
}

pub(crate) fn source(flags: u32, injected: u32, marker: usize) -> InputSource {
    if flags & injected != 0 || is_own_synthetic_tag(marker) {
        InputSource::Synthetic
    } else {
        InputSource::Physical
    }
}

pub(crate) struct Hooks([HHOOK; 2]);

impl Hooks {
    pub(crate) fn install_pair(mouse: HOOKPROC, key: HOOKPROC) -> io::Result<Self> {
        let mut hooks = Self([null_mut(); 2]);
        // SAFETY: null selects the current process module. Hooks are owned and
        // pumped by this thread; Drop also removes a partially installed pair.
        let module = unsafe { GetModuleHandleW(null()) };
        for (handle, (id, callback)) in hooks
            .0
            .iter_mut()
            .zip([(WH_MOUSE_LL, mouse), (WH_KEYBOARD_LL, key)])
        {
            // SAFETY: callbacks have the low-level Windows hook ABI.
            *handle = unsafe { SetWindowsHookExW(id, callback, module, 0) };
            if handle.is_null() {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(hooks)
    }
}

impl Drop for Hooks {
    fn drop(&mut self) {
        for handle in self.0 {
            if !handle.is_null() {
                // SAFETY: sole owner, still on the installing thread.
                unsafe { UnhookWindowsHookEx(handle) };
            }
        }
    }
}

pub(crate) fn mouse_kind(
    message: u32,
    event: &MSLLHOOKSTRUCT,
    previous: POINT,
    overlay: impl FnOnce() -> bool,
) -> Option<InputKind> {
    Some(match message {
        WM_MOUSEMOVE => InputKind::Motion {
            dx: f64::from(event.pt.x) - f64::from(previous.x),
            dy: f64::from(event.pt.y) - f64::from(previous.y),
        },
        WM_MOUSEWHEEL | WM_MOUSEHWHEEL => {
            let raw = i32::from((event.mouseData >> 16) as i16);
            let steps = raw / WHEEL_DELTA as i32;
            InputKind::Scroll {
                delta: if steps == 0 { raw.signum() } else { steps },
            }
        }
        _ => {
            let button = match message {
                WM_LBUTTONDOWN | WM_LBUTTONUP => MouseButton::Left,
                WM_RBUTTONDOWN | WM_RBUTTONUP => MouseButton::Right,
                WM_MBUTTONDOWN | WM_MBUTTONUP => MouseButton::Middle,
                _ => return None,
            };
            InputKind::Button {
                button,
                pressed: matches!(message, WM_LBUTTONDOWN | WM_RBUTTONDOWN | WM_MBUTTONDOWN),
                on_overlay: overlay(),
            }
        }
    })
}

struct Watch {
    tx: Events,
    cursor: Cell<POINT>,
}

impl Watch {
    fn mouse(&self, message: u32, event: &MSLLHOOKSTRUCT) {
        // Advance the baseline even for injected jumps.
        let previous = self.cursor.replace(event.pt);
        if let Some(kind) = mouse_kind(message, event, previous, || false) {
            let _ = self.tx.send(InputEvent {
                source: source(
                    event.flags,
                    LLMHF_INJECTED | LLMHF_LOWER_IL_INJECTED,
                    event.dwExtraInfo,
                ),
                kind,
                at: Instant::now(),
                server_time_ms: Some(event.time),
            });
        }
    }

    fn key(&self, event: &KBDLLHOOKSTRUCT) {
        let _ = self.tx.send(InputEvent {
            source: source(
                event.flags,
                LLKHF_INJECTED | LLKHF_LOWER_IL_INJECTED,
                event.dwExtraInfo,
            ),
            kind: InputKind::Key {
                key: "Key".into(),
                pressed: event.flags & LLKHF_UP == 0,
            },
            at: Instant::now(),
            server_time_ms: Some(event.time),
        });
    }
}

thread_local! { static WATCH: OnceCell<Watch> = const { OnceCell::new() }; }

unsafe extern "system" fn mouse_hook(code: i32, wp: WPARAM, lp: LPARAM) -> LRESULT {
    if code == HC_ACTION as i32 {
        WATCH.with(|cell| {
            if let Some(watch) = cell.get() {
                // SAFETY: WH_MOUSE_LL supplies this structure for HC_ACTION.
                watch.mouse(wp as u32, unsafe { &*(lp as *const MSLLHOOKSTRUCT) });
            }
        });
    }
    // SAFETY: forward unmodified; never claim input.
    unsafe { CallNextHookEx(null_mut(), code, wp, lp) }
}

unsafe extern "system" fn key_hook(code: i32, wp: WPARAM, lp: LPARAM) -> LRESULT {
    if code == HC_ACTION as i32 {
        WATCH.with(|cell| {
            if let Some(watch) = cell.get() {
                // SAFETY: WH_KEYBOARD_LL supplies this structure for HC_ACTION.
                watch.key(unsafe { &*(lp as *const KBDLLHOOKSTRUCT) });
            }
        });
    }
    // SAFETY: forward unmodified; never claim input.
    unsafe { CallNextHookEx(null_mut(), code, wp, lp) }
}

pub(super) fn run(tx: Events, ready: Ready, stop: &AtomicBool) -> io::Result<()> {
    let mut cursor = POINT::default();
    // SAFETY: writable POINT, physical coordinates as in MSLLHOOKSTRUCT.
    if unsafe { GetPhysicalCursorPos(&mut cursor) } == 0 {
        return Err(io::Error::last_os_error());
    }
    WATCH.with(|cell| {
        let _ = cell.set(Watch {
            tx,
            cursor: Cell::new(cursor),
        });
    });
    let _hooks = Hooks::install_pair(Some(mouse_hook), Some(key_hook))?;
    let _ = ready.send(());
    let mut msg = MSG::default();
    while !stop.load(Ordering::Acquire) {
        // SAFETY: no handles, this thread's own queue. The idle timeout bounds shutdown.
        unsafe {
            if MsgWaitForMultipleObjectsEx(0, null(), 50, QS_ALLINPUT, MWMO_INPUTAVAILABLE)
                == WAIT_FAILED
            {
                return Err(io::Error::last_os_error());
            }
            if PeekMessageW(&mut msg, null_mut(), 0, 0, PM_REMOVE) != 0 && msg.message == WM_QUIT {
                break;
            }
        }
    }
    Ok(())
}

#[test]
fn fusion_hook_tracks_injected_jumps_without_physical_takeover() {
    let (tx, rx) = mpsc::channel();
    let watch = Watch {
        tx,
        cursor: Cell::default(),
    };
    for (x, flags, dw_extra_info) in [
        (120, LLMHF_INJECTED, 0),
        (800, 0, KIKI_SYNTHETIC_INPUT_TAG),
        (803, 0, 0),
    ] {
        watch.mouse(
            WM_MOUSEMOVE,
            &MSLLHOOKSTRUCT {
                pt: POINT { x, y: 9 },
                flags,
                dwExtraInfo: dw_extra_info,
                ..Default::default()
            },
        );
    }
    for flags in [LLKHF_INJECTED, LLKHF_UP] {
        watch.key(&KBDLLHOOKSTRUCT {
            flags,
            ..Default::default()
        });
    }
    let events: Vec<_> = rx.try_iter().collect();
    use InputSource::*;
    assert_eq!(
        events.iter().map(|e| e.source).collect::<Vec<_>>(),
        [Synthetic, Synthetic, Physical, Synthetic, Physical]
    );
    assert_eq!(events[2].kind, InputKind::Motion { dx: 3., dy: 0. });
    assert!(matches!(
        events[4].kind,
        InputKind::Key { pressed: false, .. }
    ));
}
