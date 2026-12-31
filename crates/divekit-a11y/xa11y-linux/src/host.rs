//! X11 session named by the host process.
//!
//! A process started outside the graphical session, such as a user service that finds the session at
//! run time, has no usable `DISPLAY`, `XAUTHORITY` or `XDG_SESSION_TYPE`. Such a host installs an
//! [`X11Connector`] instead. While one is installed, every X11 connection of this crate comes from it
//! and backend selection treats the session as X11. Without one, the environment decides as before.

use std::sync::{Arc, PoisonError, RwLock};

use x11rb::rust_connection::RustConnection;

/// Opens a connection to the host's X11 session and returns it with the screen number.
pub type X11Connector = Arc<dyn Fn() -> std::io::Result<(RustConnection, usize)> + Send + Sync>;

static CONNECTOR: RwLock<Option<X11Connector>> = RwLock::new(None);

/// Installs the host's X11 connector, or removes it with `None`.
///
/// A provider selects its window backend when it is created, so install the connector first.
pub fn set_x11_connector(connector: Option<X11Connector>) {
    *CONNECTOR.write().unwrap_or_else(PoisonError::into_inner) = connector;
}

pub(crate) fn hosted() -> bool {
    CONNECTOR
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .is_some()
}

/// Connects through the host's connector, or to `$DISPLAY` when there is none.
pub(crate) fn connect_x11() -> std::io::Result<(RustConnection, usize)> {
    let connector = CONNECTOR
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    match connector {
        Some(connect) => connect(),
        None => RustConnection::connect(None).map_err(std::io::Error::other),
    }
}
