// OS-level child process tree lifecycle management (Win32 Job Object / Unix process group).
// Every `unsafe` block carries a `// SAFETY:` justification.
#![allow(unsafe_code)]

use std::process::{Child, Command};

#[cfg(windows)]
mod platform {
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
        job: Option<OwnedHandle>,
    }

    pub fn configure_command(cmd: &mut Command) {
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    pub fn adopt(child: &Child) -> Guard {
        // SAFETY: null security attributes and null name create a new anonymous job object
        // owned exclusively by this guard.
        let raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Guard { job: None };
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
            return Guard { job: None };
        }
        // SAFETY: `job` is owned and live, and `child` holds an open process handle across the
        // call. Failure (for example if already in a non-nesting job) leaves `job` harmlessly empty.
        let assigned = unsafe { AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) != 0 };
        if assigned {
            Guard { job: Some(job) }
        } else {
            Guard { job: None }
        }
    }

    impl Guard {
        pub fn terminate(&self) {
            if let Some(job) = &self.job {
                // SAFETY: `job` is a live Win32 job object handle owned by `self`.
                unsafe {
                    TerminateJobObject(job.as_raw_handle(), 1);
                }
            }
        }
    }
}

#[cfg(unix)]
mod platform {
    use std::os::unix::process::CommandExt;
    use std::process::{Child, Command};

    pub struct Guard {
        pgid: Option<i32>,
    }

    pub fn configure_command(cmd: &mut Command) {
        cmd.process_group(0);
    }

    pub fn adopt(child: &Child) -> Guard {
        let pid = i32::try_from(child.id()).ok().filter(|p| *p > 0);
        Guard { pgid: pid }
    }

    impl Guard {
        pub fn terminate(&self) {
            if let Some(pgid) = self.pgid {
                // SAFETY: `pgid > 0`, so `-pgid` targets only the child's isolated process group
                // created via `process_group(0)`.
                unsafe {
                    libc::kill(-pgid, libc::SIGTERM);
                }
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
    use std::process::{Child, Command};

    pub struct Guard;

    pub fn configure_command(_cmd: &mut Command) {}

    pub fn adopt(_child: &Child) -> Guard {
        Guard
    }

    impl Guard {
        pub fn terminate(&self) {}
    }
}

/// Keeps an ACP child process bound to an OS-level process tree container.
///
/// On Windows, the guard owns a Win32 Job Object configured with
/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`. On Unix, it places the child in an
/// isolated process group and sends `SIGTERM` to the group on teardown.
pub struct ProcessTreeGuard(platform::Guard);

impl ProcessTreeGuard {
    pub fn configure_command(cmd: &mut Command) {
        platform::configure_command(cmd);
    }

    #[must_use]
    pub fn adopt(child: &Child) -> Self {
        Self(platform::adopt(child))
    }

    pub fn terminate(&self) {
        self.0.terminate();
    }
}
