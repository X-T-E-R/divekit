use std::os::fd::{AsFd, OwnedFd};

use futures::stream;
use tokio::io::unix::AsyncFd;
use x11rb::protocol::Event;
#[cfg(test)]
use x11rb::protocol::xinput;

use super::*;

pub const PILL_ATOM: &[u8] = b"_DESKDIVE_PILL";

pub use crate::input_monitor::platform::XInputSources;
#[cfg(test)]
use crate::input_monitor::platform::displacement;
use crate::input_monitor::platform::select_events;

struct Subscription {
    conn: RustConnection,
    root: Window,
    sources: XInputSources,
    escape: u8,
    pill_atom: u32,
}

impl Subscription {
    fn open() -> XResult<Self> {
        let (conn, screen) = x11rb::connect(None)?;
        let root = conn.setup().roots[screen].root;
        let sources = XInputSources::query(&conn)?;
        let escape = keyboard::escape(&conn)?;
        let pill_atom = conn.intern_atom(false, PILL_ATOM)?.reply()?.atom;
        select_events(&conn, root)?;
        Ok(Self {
            conn,
            root,
            sources,
            escape,
            pill_atom,
        })
    }

    fn on_overlay(&self) -> XResult<bool> {
        let child = self.conn.query_pointer(self.root)?.reply()?.child;
        if child == x11rb::NONE {
            return Ok(false);
        }
        Ok(self
            .conn
            .get_property(false, child, self.pill_atom, AtomEnum::CARDINAL, 0, 1)?
            .reply()?
            .value32()
            .and_then(|mut values| values.next())
            == Some(1))
    }

    fn convert(&mut self, event: Event) -> XResult<Option<InputEvent>> {
        match event {
            Event::XinputHierarchy(_) => {
                self.sources = XInputSources::devices(&self.conn)?;
                return Ok(None);
            }
            Event::MappingNotify(_) => {
                self.escape = keyboard::escape(&self.conn)?;
                return Ok(None);
            }
            _ => Ok(crate::input_monitor::platform::convert(
                &self.sources,
                event,
                Some(u32::from(self.escape)),
                || self.on_overlay().unwrap_or(false),
            )),
        }
    }

    async fn next(&mut self, fd: &AsyncFd<OwnedFd>) -> XResult<InputEvent> {
        loop {
            while let Some(e) = self.conn.poll_for_event()? {
                if let Some(event) = self.convert(e)? {
                    return Ok(event);
                }
            }
            fd.readable().await?.clear_ready();
        }
    }
}

pub(super) fn subscribe() -> BoxStream<'static, Result<InputEvent, DesktopError>> {
    // Install the XI selection before returning, even if the caller applies an
    // action before its first poll. Dropping the stream closes the connection.
    let sub = match Subscription::open() {
        Ok(sub) => sub,
        Err(error) => {
            return Box::pin(stream::once(async move {
                Err(DesktopError::Unavailable(error.to_string()))
            }));
        }
    };
    Box::pin(stream::try_unfold(
        (sub, None),
        |(mut sub, fd)| async move {
            let fd = match fd {
                Some(fd) => fd,
                None => {
                    let fd = sub
                        .conn
                        .stream()
                        .as_fd()
                        .try_clone_to_owned()
                        .map_err(backend)?;
                    // SAFETY: AsyncFd owns this dedicated duplicate for its entire lifetime.
                    unsafe { AsyncFd::register(fd) }.map_err(backend)?
                }
            };
            let event = sub.next(&fd).await.map_err(backend)?;
            Ok(Some((event, (sub, Some(fd)))))
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn a_drifting_server_never_moves_takeover_into_the_future() {
        if std::env::var_os("DISPLAY").is_none() {
            return;
        }
        let mut subscription = Subscription::open().unwrap();
        for time in [42, 90_042, 90_392, u32::MAX - 100, 249] {
            let press = xinput::RawKeyPressEvent {
                time,
                detail: u32::from(subscription.escape),
                ..Default::default()
            };
            let event = subscription
                .convert(Event::XinputRawKeyPress(press))
                .unwrap()
                .unwrap();
            assert_eq!(event.at, Instant::now());
            assert_eq!(event.server_time_ms, Some(time));
        }
    }

    #[test]
    fn raw_axes_follow_mask_and_signed_fixed_point() {
        let raw = [xinput::Fp3232 {
            integral: -2,
            frac: 1 << 31,
        }];
        assert_eq!(displacement(2, &raw), (0.0, -1.5));
        assert_eq!(displacement(1, &raw), (-1.5, 0.0));
        assert_eq!(displacement(4, &raw), (0.0, 0.0));
    }
}
