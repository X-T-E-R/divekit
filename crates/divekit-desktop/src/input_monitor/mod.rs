//! Explicitly installed, observation-only input source. Start once per seat on a
//! blocking host thread. Keys are anonymous activity edges, not text or shortcuts.
//! On Windows the writer (not this source) can use `Win32Desktop::release_button_in_place`
//! with `driver`, or send just the owned button's UP flag, without MOVE or ABSOLUTE.
use crate::input_events::{InputEvent, InputKind, InputSource, MouseButton};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
};
use tokio::time::Instant;

#[cfg(windows)]
pub(crate) mod windows;
#[cfg(windows)]
use windows as platform;
#[cfg(windows)]
pub use windows::{KIKI_SYNTHETIC_INPUT_TAG, is_own_synthetic_tag};
#[cfg(target_os = "macos")]
#[path = "macos.rs"]
pub(crate) mod platform;
#[cfg(target_os = "macos")]
pub use platform::marker;
#[cfg(target_os = "linux")]
#[path = "x11.rs"]
pub(crate) mod platform;
#[cfg(target_os = "linux")]
pub use platform::{X11Connector, set_x11_connector};

pub struct InputMonitor {
    events: mpsc::Receiver<InputEvent>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<io::Result<()>>>,
}

type Ready = mpsc::Sender<()>;
type Events = mpsc::Sender<InputEvent>;

impl InputMonitor {
    /// Returns only after OS registration, or reports the startup error after cleanup.
    /// Linux monitors the X11 seat on DISPLAY, or the one named with [`set_x11_connector`], not a native
    /// Wayland session.
    pub fn start() -> io::Result<Self> {
        #[cfg(any(windows, target_os = "macos", target_os = "linux"))]
        return Self::spawn(platform::run);
        #[cfg(not(any(windows, target_os = "macos", target_os = "linux")))]
        Err(io::ErrorKind::Unsupported.into())
    }

    fn spawn(
        run: impl FnOnce(Events, Ready, &AtomicBool) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let (tx, events) = mpsc::channel();
        let (ready, installed) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let worker = thread::Builder::new()
            .name("input-monitor".into())
            .spawn(move || run(tx, ready, &flag))?;
        let mut monitor = Self {
            events,
            stop,
            worker: Some(worker),
        };
        if installed.recv().is_err() {
            monitor.shutdown()?;
            return Err(io::Error::other("monitor stopped before installation"));
        }
        Ok(monitor)
    }

    /// A disconnected channel indicates the listener exited. Call `stop` for its result.
    pub fn events(&self) -> &mpsc::Receiver<InputEvent> {
        &self.events
    }

    /// Join the listener after releasing its OS subscription, also done on Drop.
    pub fn stop(mut self) -> io::Result<()> {
        self.shutdown()
    }

    fn shutdown(&mut self) -> io::Result<()> {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| io::Error::other("input listener panicked"))??;
        }
        Ok(())
    }
}

impl Drop for InputMonitor {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fusion_monitor_joins_on_stop_drop_and_registration_failure() {
        for explicit in [true, false] {
            let (released, check) = mpsc::channel();
            let monitor = InputMonitor::spawn(move |events, ready, stop| {
                ready.send(()).unwrap();
                events
                    .send(InputEvent {
                        source: InputSource::Physical,
                        at: Instant::now(),
                        server_time_ms: None,
                        kind: InputKind::Scroll { delta: 13 },
                    })
                    .unwrap();
                while !stop.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                released.send(()).unwrap();
                Ok(())
            })
            .unwrap();
            assert_eq!(
                monitor.events().recv().unwrap().kind,
                InputKind::Scroll { delta: 13 }
            );
            assert!(check.try_recv().is_err());
            if explicit {
                monitor.stop().unwrap()
            } else {
                drop(monitor)
            }
            check.try_recv().unwrap();
        }
        let err = InputMonitor::spawn(|_, _, _| Err(io::ErrorKind::PermissionDenied.into()));
        assert_eq!(err.err().unwrap().kind(), io::ErrorKind::PermissionDenied);
    }
}
