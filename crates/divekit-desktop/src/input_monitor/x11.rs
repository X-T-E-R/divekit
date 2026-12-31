use super::*;
use std::os::fd::AsRawFd;
use x11rb::{
    connection::Connection,
    protocol::{
        Event,
        xinput::{self, ConnectionExt as _, Device, DeviceType, EventMask, XIEventMask as Mask},
    },
    rust_connection::RustConnection,
};
type XResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Opens a connection to the host's X11 session and returns it with the screen number.
pub type X11Connector = Arc<dyn Fn() -> io::Result<(RustConnection, usize)> + Send + Sync>;

static CONNECTOR: std::sync::RwLock<Option<X11Connector>> = std::sync::RwLock::new(None);

/// Names the X11 seat to monitor for a host started outside the graphical session, which has no usable
/// `DISPLAY` or `XAUTHORITY`. While a connector is installed, [`InputMonitor::start`] connects through it
/// and does not consult `WAYLAND_DISPLAY` or `XDG_SESSION_TYPE`. `None` restores the environment.
pub fn set_x11_connector(connector: Option<X11Connector>) {
    *CONNECTOR.write().unwrap_or_else(std::sync::PoisonError::into_inner) = connector;
}

/// Raw events carry a master deviceid and, from XI 2.1, the actual sourceid.
/// Only XTEST slave devices are synthetic. Unknown IDs count as human input.
pub struct XInputSources {
    synthetic: Vec<u16>,
    #[cfg(feature = "driver")]
    pointers: Vec<u16>,
}

impl XInputSources {
    pub fn from_devices(devices: &[xinput::XIDeviceInfo]) -> Self {
        Self {
            #[cfg(feature = "driver")]
            pointers: devices
                .iter()
                .filter(|d| d.enabled && d.type_ == DeviceType::SLAVE_POINTER)
                .map(|d| d.deviceid)
                .collect(),
            synthetic: devices
                .iter()
                .filter(|d| {
                    (d.type_ == DeviceType::SLAVE_POINTER && d.name.ends_with(b" XTEST pointer"))
                        || (d.type_ == DeviceType::SLAVE_KEYBOARD
                            && d.name.ends_with(b" XTEST keyboard"))
                })
                .map(|d| d.deviceid)
                .collect(),
        }
    }

    pub fn classify(&self, sourceid: u16) -> InputSource {
        if self.synthetic.contains(&sourceid) {
            InputSource::Synthetic
        } else {
            InputSource::Physical
        }
    }

    // Unknown sources still cause takeover, but cannot authorize a review.
    #[cfg(feature = "driver")]
    pub fn physical_pointer(&self, sourceid: u16) -> bool {
        self.pointers.contains(&sourceid) && self.classify(sourceid) == InputSource::Physical
    }

    #[cfg(all(test, feature = "driver"))]
    pub fn allow_source_for_test(&mut self, sourceid: u16) {
        self.synthetic.retain(|&id| id != sourceid);
        if !self.pointers.contains(&sourceid) {
            self.pointers.push(sourceid);
        }
    }

    pub fn query(conn: &RustConnection) -> XResult<Self> {
        let version = conn.xinput_xi_query_version(2, 1)?.reply()?;
        if (version.major_version, version.minor_version) < (2, 1) {
            return Err("XI 2.1".into());
        }
        Self::devices(conn)
    }

    pub fn devices(conn: &RustConnection) -> XResult<Self> {
        Ok(Self::from_devices(
            &conn.xinput_xi_query_device(Device::ALL)?.reply()?.infos,
        ))
    }
}

pub(crate) fn select_events(conn: &RustConnection, root: u32) -> XResult<()> {
    conn.xinput_xi_select_events(
        root,
        &[
            EventMask {
                deviceid: Device::ALL_MASTER.into(),
                mask: vec![
                    Mask::RAW_MOTION
                        | Mask::RAW_BUTTON_PRESS
                        | Mask::RAW_BUTTON_RELEASE
                        | Mask::RAW_KEY_PRESS
                        | Mask::RAW_KEY_RELEASE,
                ],
            },
            EventMask {
                deviceid: Device::ALL.into(),
                mask: vec![Mask::HIERARCHY],
            },
        ],
    )?
    .check()?;
    Ok(())
}

// XI valuators are sparse. On a Y-only update axisvalues[0] is Y.
pub(crate) fn displacement(mask: u32, values: &[xinput::Fp3232]) -> (f64, f64) {
    let mut values = values
        .iter()
        .map(|v| f64::from(v.integral) + f64::from(v.frac) / 4294967296.0);
    let mut axis = |bit: u32| {
        if mask & bit != 0 {
            values.next().unwrap_or(0.0)
        } else {
            0.0
        }
    };
    (axis(1), axis(2))
}

pub(crate) fn convert(
    sources: &XInputSources,
    event: Event,
    escape: Option<u32>,
    overlay: impl FnOnce() -> bool,
) -> Option<InputEvent> {
    let pressed = matches!(
        &event,
        Event::XinputRawButtonPress(_) | Event::XinputRawKeyPress(_)
    );
    let (sourceid, server_ms, kind) = match event {
        Event::XinputRawKeyPress(e) | Event::XinputRawKeyRelease(e) => {
            // Holding Escape must not count as multiple emergency taps.
            if pressed && e.flags.contains(xinput::KeyEventFlags::KEY_REPEAT) {
                return None;
            }
            // Report key activity without collecting text from other apps.
            let key = if Some(e.detail) == escape {
                "Escape"
            } else {
                "Key"
            };
            (
                e.sourceid,
                e.time,
                InputKind::Key {
                    key: key.into(),
                    pressed,
                },
            )
        }
        Event::XinputRawMotion(e) => {
            let (dx, dy) =
                displacement(e.valuator_mask.first().copied().unwrap_or(0), &e.axisvalues);
            if dx == 0.0 && dy == 0.0 {
                return None;
            }
            (e.sourceid, e.time, InputKind::Motion { dx, dy })
        }
        Event::XinputRawButtonPress(e) | Event::XinputRawButtonRelease(e) => {
            let kind = match e.detail {
                4 | 5 if pressed => InputKind::Scroll {
                    delta: if e.detail == 4 { 1 } else { -1 },
                },
                1..=3 => InputKind::Button {
                    button: match e.detail {
                        1 => MouseButton::Left,
                        2 => MouseButton::Middle,
                        _ => MouseButton::Right,
                    },
                    pressed,
                    on_overlay: overlay(),
                },
                _ => return None,
            };
            (e.sourceid, e.time, kind)
        }
        _ => return None,
    };
    Some(InputEvent {
        source: sources.classify(sourceid),
        at: Instant::now(),
        server_time_ms: Some(server_ms),
        kind,
    })
}

pub(super) fn run(tx: Events, ready: Ready, stop: &AtomicBool) -> io::Result<()> {
    let connector = CONNECTOR
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let (conn, screen) = match connector {
        Some(connect) => connect()?,
        None => {
            if std::env::var_os("WAYLAND_DISPLAY").is_some()
                || std::env::var("XDG_SESSION_TYPE").as_deref() == Ok("wayland")
            {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "XWayland cannot monitor the Wayland seat",
                ));
            }
            RustConnection::connect(None).map_err(io::Error::other)?
        }
    };
    let mut sources = XInputSources::query(&conn).map_err(io::Error::other)?;
    select_events(&conn, conn.setup().roots[screen].root).map_err(io::Error::other)?;
    let mut fd = libc::pollfd {
        fd: conn.stream().as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let _ = ready.send(());
    while !stop.load(Ordering::Acquire) {
        match conn.poll_for_event().map_err(io::Error::other)? {
            Some(Event::XinputHierarchy(_)) => {
                sources = XInputSources::devices(&conn).map_err(io::Error::other)?
            }
            Some(event) => {
                if let Some(event) = convert(&sources, event, None, || false) {
                    if tx.send(event).is_err() {
                        break;
                    }
                }
            }
            None => {
                // SAFETY: the connection owns this descriptor until the listener exits.
                if unsafe { libc::poll(&mut fd, 1, 50) } < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() != io::ErrorKind::Interrupted {
                        return Err(err);
                    }
                }
            }
        }
    }
    Ok(())
}
