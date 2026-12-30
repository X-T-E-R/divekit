use super::*;
use core_graphics::event::{
    CGEvent, CGEventFlags as Flags, CGEventTap, CGEventTapLocation as Tap, CGEventTapOptions,
    CGEventTapPlacement, CGEventType as Event, CallbackResult, EventField as Field, KeyCode,
};
use std::{cell::Cell, ffi::c_void};

unsafe extern "C" {
    pub(crate) fn CGPreflightListenEventAccess() -> bool;
    pub(crate) static kCFRunLoopDefaultMode: *const c_void;
    pub(crate) fn CFRunLoopRunInMode(mode: *const c_void, seconds: f64, once: u8) -> i32;
}

pub fn marker() -> i64 {
    0x4453_4b44_0000_0000 | i64::from(std::process::id())
}

pub(crate) fn modifier(code: u16) -> Flags {
    match code {
        KeyCode::COMMAND | KeyCode::RIGHT_COMMAND => Flags::CGEventFlagCommand,
        KeyCode::SHIFT | KeyCode::RIGHT_SHIFT => Flags::CGEventFlagShift,
        KeyCode::OPTION | KeyCode::RIGHT_OPTION => Flags::CGEventFlagAlternate,
        KeyCode::CONTROL | KeyCode::RIGHT_CONTROL => Flags::CGEventFlagControl,
        KeyCode::FUNCTION => Flags::CGEventFlagSecondaryFn,
        KeyCode::CAPS_LOCK => Flags::CGEventFlagAlphaShift,
        _ => Flags::empty(),
    }
}

pub(crate) fn tap_events() -> Vec<Event> {
    use Event::*;
    vec![
        MouseMoved,
        LeftMouseDragged,
        RightMouseDragged,
        OtherMouseDragged,
        LeftMouseDown,
        LeftMouseUp,
        RightMouseDown,
        RightMouseUp,
        OtherMouseDown,
        OtherMouseUp,
        ScrollWheel,
        KeyDown,
        KeyUp,
        FlagsChanged,
    ]
}
pub(crate) fn classify(
    event: &CGEvent,
    kind: Event,
    scale: impl FnOnce() -> f64,
    overlay: impl FnOnce() -> bool,
    key_name: impl FnOnce(u16, Flags) -> String,
) -> Option<InputEvent> {
    use Event::*;
    let source = if event.get_integer_value_field(Field::EVENT_SOURCE_USER_DATA) == marker() {
        InputSource::Synthetic
    } else {
        InputSource::Physical
    };
    let kind = match kind {
        MouseMoved | LeftMouseDragged | RightMouseDragged | OtherMouseDragged => {
            let scale = scale();
            InputKind::Motion {
                dx: event.get_integer_value_field(Field::MOUSE_EVENT_DELTA_X) as f64 * scale,
                dy: event.get_integer_value_field(Field::MOUSE_EVENT_DELTA_Y) as f64 * scale,
            }
        }
        LeftMouseDown | LeftMouseUp | RightMouseDown | RightMouseUp | OtherMouseDown
        | OtherMouseUp => {
            let button = match kind {
                LeftMouseDown | LeftMouseUp => MouseButton::Left,
                RightMouseDown | RightMouseUp => MouseButton::Right,
                _ => MouseButton::Middle,
            };
            InputKind::Button {
                button,
                pressed: matches!(kind, LeftMouseDown | RightMouseDown | OtherMouseDown),
                on_overlay: overlay(),
            }
        }
        ScrollWheel => InputKind::Scroll {
            delta: event.get_integer_value_field(Field::SCROLL_WHEEL_EVENT_DELTA_AXIS_1) as i32,
        },
        KeyDown | KeyUp | FlagsChanged => {
            let code = event.get_integer_value_field(Field::KEYBOARD_EVENT_KEYCODE) as u16;
            if code == KeyCode::ESCAPE
                && matches!(kind, KeyDown)
                && event.get_integer_value_field(Field::KEYBOARD_EVENT_AUTOREPEAT) != 0
            {
                return None;
            }
            let flags = event.get_flags();
            let pressed = matches!(kind, KeyDown)
                || (matches!(kind, FlagsChanged) && flags.intersects(modifier(code)));
            // A held shortcut repeats, but it was pressed only once.
            let repeat = matches!(kind, KeyDown)
                && event.get_integer_value_field(Field::KEYBOARD_EVENT_AUTOREPEAT) != 0;
            let key = if repeat {
                "Key".into()
            } else {
                key_name(code, flags)
            };
            InputKind::Key { key, pressed }
        }
        _ => return None,
    };
    Some(InputEvent {
        server_time_ms: None,
        at: Instant::now(),
        kind,
        source,
    })
}

pub(super) fn run(tx: Events, ready: Ready, stop: &AtomicBool) -> io::Result<()> {
    // SAFETY: preflight only, never request a permission prompt.
    if !unsafe { CGPreflightListenEventAccess() } {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Input Monitoring",
        ));
    }
    let mut ready = Some(ready);
    while !stop.load(Ordering::Acquire) {
        let disabled = Cell::new(None);
        // with_enabled calls CGEventTapEnable and drops the old tap before a timeout retry.
        CGEventTap::with_enabled(
            Tap::AnnotatedSession,
            CGEventTapPlacement::HeadInsertEventTap,
            CGEventTapOptions::ListenOnly,
            tap_events(),
            |_, kind, event| {
                if matches!(
                    kind,
                    Event::TapDisabledByTimeout | Event::TapDisabledByUserInput
                ) {
                    disabled.set(Some(kind));
                } else if let Some(event) =
                    classify(event, kind, || 1., || false, |_, _| "Key".into())
                {
                    let _ = tx.send(event);
                }
                CallbackResult::Keep
            },
            || {
                if let Some(ready) = ready.take() {
                    let _ = ready.send(());
                }
                while !stop.load(Ordering::Acquire) && disabled.get().is_none() {
                    // SAFETY: pump the tap on the thread where it was installed.
                    unsafe {
                        CFRunLoopRunInMode(kCFRunLoopDefaultMode, 0.1, 1);
                    }
                }
            },
        )
        .map_err(|_| io::Error::other("CGEventTapCreate failed"))?;
        if matches!(disabled.get(), Some(Event::TapDisabledByUserInput)) {
            return Err(io::Error::other("Quartz input tap disabled by user input"));
        }
    }
    Ok(())
}
