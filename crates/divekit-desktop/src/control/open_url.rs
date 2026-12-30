//! Launch a validated HTTP(S) URL using the system handler without inheriting stdio.
use std::process::Stdio;

use tokio::process::Command;
use url::Url;

use crate::desktop::DesktopError;

pub(super) async fn launch(target: &Url) -> Result<(), DesktopError> {
    let mut command = launcher(target);
    let status = command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await
        .map_err(|err| DesktopError::Unavailable(err.to_string()))?;
    if !status.success() {
        return Err(DesktopError::Backend(format!("open_url failed: {status}")));
    }
    Ok(())
}

fn launcher(target: &Url) -> Command {
    #[cfg(target_os = "linux")]
    let mut command = Command::new("xdg-open");
    #[cfg(target_os = "macos")]
    let mut command = Command::new("open");
    #[cfg(not(windows))]
    command.arg(target.as_str());
    #[cfg(windows)]
    let mut command = Command::new("powershell.exe");
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
        command.env_remove("PSModulePath");
        command.env("DESKDIVE_URL", target.as_str()).args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "try { Start-Process -FilePath $env:DESKDIVE_URL -ErrorAction Stop; exit 0 } catch { exit 1 }",
        ]);
    }
    command
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    #[cfg(target_os = "windows")]
    fn windows_open_url_invocation(command: &Command) -> (String, std::ffi::OsString) {
        let std_cmd = command.as_std();
        assert_eq!(std_cmd.get_program(), "powershell.exe");
        let args: Vec<_> = std_cmd.get_args().collect();
        let pos = args
            .iter()
            .position(|arg| *arg == "-Command")
            .expect("missing -Command argument");
        let script = args[pos + 1]
            .to_str()
            .expect("non-UTF-8 PowerShell script")
            .to_owned();
        let envs: Vec<_> = std_cmd.get_envs().collect();
        assert!(envs.contains(&(std::ffi::OsStr::new("PSModulePath"), None)));
        let url = envs
            .iter()
            .find_map(|(k, v)| (*k == std::ffi::OsStr::new("DESKDIVE_URL")).then_some(*v))
            .flatten()
            .expect("missing DESKDIVE_URL environment variable")
            .to_os_string();
        (script, url)
    }

    #[cfg(target_os = "windows")]
    #[test]
    fn windows_open_url_dispatches_and_preserves_query_separators() {
        let target = "https://example.org/search?a=1&b=2";
        let command = launcher(&Url::parse(target).unwrap());
        let (script, env_url) = windows_open_url_invocation(&command);
        let dir = tempfile::tempdir().unwrap();
        let capture = dir.path().join("captured-url.txt");
        let wrapped = format!(
            "function Start-Process {{ \
                [CmdletBinding()] \
                param([Parameter(Mandatory=$true)][string]$FilePath) \
                if ($PSBoundParameters['ErrorAction'] -ne 'Stop') {{ throw 'expected -ErrorAction Stop' }} \
                Set-Content -LiteralPath $env:DESKDIVE_CAPTURE -Value $FilePath -NoNewline \
            }}; \
            {script}"
        );
        let status = {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            std::process::Command::new(command.as_std().get_program())
                .creation_flags(CREATE_NO_WINDOW)
                .env_remove("PSModulePath")
                .env("DESKDIVE_URL", &env_url)
                .env("DESKDIVE_CAPTURE", &capture)
                .args(["-NoProfile", "-NonInteractive", "-Command", &wrapped])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap()
        };
        assert!(status.success(), "expected zero exit code, got {status}");
        assert_eq!(std::fs::read_to_string(&capture).unwrap(), target);
    }

    #[cfg(target_os = "windows")]
    #[test]
    fn windows_open_url_propagates_nonzero_exit_on_failure() {
        let target = "https://example.org/fail?a=1&b=2";
        let command = launcher(&Url::parse(target).unwrap());
        let (script, env_url) = windows_open_url_invocation(&command);
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("invoked.txt");
        let wrapped = format!(
            "function Start-Process {{ \
                [CmdletBinding()] \
                param([Parameter(Mandatory=$true)][string]$FilePath) \
                if ($PSBoundParameters['ErrorAction'] -ne 'Stop') {{ throw 'expected -ErrorAction Stop' }} \
                Set-Content -LiteralPath $env:DESKDIVE_CAPTURE -Value $FilePath -NoNewline; \
                throw 'simulated Start-Process failure' \
            }}; \
            {script}"
        );
        let status = {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            std::process::Command::new(command.as_std().get_program())
                .creation_flags(CREATE_NO_WINDOW)
                .env_remove("PSModulePath")
                .env("DESKDIVE_URL", &env_url)
                .env("DESKDIVE_CAPTURE", &marker)
                .args(["-NoProfile", "-NonInteractive", "-Command", &wrapped])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap()
        };
        assert!(
            !status.success(),
            "expected nonzero exit code when Start-Process fails, got {status}"
        );
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), target);
    }
}
