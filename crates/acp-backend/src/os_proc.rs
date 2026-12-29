// OS-level child process tree lifecycle management (Win32 Job Object / Unix process group).
// Every `unsafe` block carries a `// SAFETY:` justification.
#![allow(unsafe_code)]

use std::io;
use std::process::{Child, Command};

#[cfg(windows)]
mod platform {
    use std::io;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::os::windows::process::CommandExt;
    use std::process::{Child, Command};

    use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject, TerminateJobObject,
    };

    /// Hide console windows for spawned ACP binaries on Windows.
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    pub struct Guard {
        job: OwnedHandle,
    }

    pub fn configure_command(cmd: &mut Command) {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    pub fn adopt(child: &Child) -> io::Result<Guard> {
        // SAFETY: null security attributes and null name create a new anonymous job object
        // owned exclusively by this guard.
        let raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `CreateJobObjectW` returned a valid, uniquely owned kernel handle.
        let job = unsafe { OwnedHandle::from_raw_handle(raw) };
        // SAFETY: `JOBOBJECT_EXTENDED_LIMIT_INFORMATION` is a Win32 POD struct whose all-zero
        // bit pattern is valid.
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let size = std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32;
        // SAFETY: `job` is a live job object handle owned here and `info` is valid for `size`
        // bytes matching `JobObjectExtendedLimitInformation`.
        let configured = unsafe {
            SetInformationJobObject(
                job.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                (&raw const info).cast(),
                size,
            ) != 0
        };
        if !configured {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `job` is owned and live, and `child` holds an open process handle across the
        // call.
        let assigned =
            unsafe { AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) != 0 };
        if !assigned {
            return Err(io::Error::last_os_error());
        }
        Ok(Guard { job })
    }

    impl Guard {
        pub fn terminate(&self) {
            // SAFETY: `self.job` is a live Win32 job object handle owned by `self`.
            unsafe {
                TerminateJobObject(self.job.as_raw_handle(), 1);
            }
        }
    }
}

#[cfg(unix)]
mod platform {
    use std::io;
    use std::os::unix::process::CommandExt;
    use std::process::{Child, Command};
    use std::thread;
    use std::time::{Duration, Instant};

    const TERM_POLL_STEP: Duration = Duration::from_millis(20);
    const TERM_GRACE_PERIOD: Duration = Duration::from_millis(500);

    pub struct Guard {
        pgid: i32,
    }

    pub fn configure_command(cmd: &mut Command) {
        cmd.process_group(0);
    }

    pub fn adopt(child: &Child) -> io::Result<Guard> {
        let pgid = i32::try_from(child.id())
            .ok()
            .filter(|p| *p > 0)
            .ok_or_else(|| io::Error::other("invalid child pid"))?;
        Ok(Guard { pgid })
    }

    impl Guard {
        pub fn terminate(&self) {
            // SAFETY: `self.pgid > 0`, so `-self.pgid` targets only the child's isolated process
            // group created via `process_group(0)`.
            let sigterm_rc = unsafe { libc::kill(-self.pgid, libc::SIGTERM) };
            if sigterm_rc == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                return;
            }

            let deadline = Instant::now() + TERM_GRACE_PERIOD;
            loop {
                // SAFETY: signal 0 only probes whether the isolated process group still exists.
                let probe_rc = unsafe { libc::kill(-self.pgid, 0) };
                if probe_rc == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                    return;
                }
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                thread::sleep(TERM_POLL_STEP.min(deadline.saturating_duration_since(now)));
            }

            // SAFETY: `self.pgid > 0`, escalating to `SIGKILL` for the isolated process group
            // after the grace period expired.
            unsafe {
                libc::kill(-self.pgid, libc::SIGKILL);
            }
        }
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            self.terminate();
        }
    }
}

#[cfg(not(any(windows, unix)))]
mod platform {
    use std::io;
    use std::process::{Child, Command};

    pub struct Guard;

    pub fn configure_command(_cmd: &mut Command) {}

    pub fn adopt(_child: &Child) -> io::Result<Guard> {
        Ok(Guard)
    }

    impl Guard {
        pub fn terminate(&self) {}
    }
}

/// Keeps an ACP child process bound to an OS-level process tree container.
///
/// On Windows, the guard owns a Win32 Job Object configured with
/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`. On Unix, it places the child in an
/// isolated process group, sends `SIGTERM`, waits briefly, and escalates to
/// `SIGKILL` if the group is still alive.
pub struct ProcessTreeGuard(platform::Guard);

impl ProcessTreeGuard {
    pub fn configure_command(cmd: &mut Command) {
        platform::configure_command(cmd);
    }

    pub fn adopt(child: &Child) -> io::Result<Self> {
        platform::adopt(child).map(Self)
    }

    pub fn terminate(&self) {
        self.0.terminate();
    }
}
