//! Linux NBD device lifecycle.
//!
//! The kernel NBD client is configured through ioctls on `/dev/nbdN`:
//! block size, device size, advertised flags, the server socket and finally
//! `NBD_DO_IT`, which blocks in a dedicated thread until disconnect.
//!
//! Leak safety: every intermediate configuration step is wrapped in a guard
//! that clears the socket if it was already installed. A successful attach
//! returns an `AttachedDevice` whose `DeviceLease` issues `NBD_DISCONNECT` and
//! `NBD_CLEAR_SOCK` on drop, so partial failures and abrupt client
//! disconnects release the device instead of exhausting `/dev/nbdN`.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::thread::JoinHandle;

use crate::core::error::AppError;
use crate::nbd::backend::NBD_BLOCK_SIZE;
use crate::nbd::protocol::{DEFAULT_SERVER_FLAGS, NBD_FLAG_HAS_FLAGS};

// Linux ioctl numbers from <linux/nbd.h>.
const NBD_SET_SOCK: u64 = 0xab00;
const NBD_SET_BLKSIZE: u64 = 0xab01;
const NBD_DO_IT: u64 = 0xab03;
const NBD_CLEAR_SOCK: u64 = 0xab04;
const NBD_SET_SIZE_BLOCKS: u64 = 0xab07;
const NBD_DISCONNECT: u64 = 0xab08;
const NBD_SET_TIMEOUT: u64 = 0xab09;
const NBD_SET_FLAGS: u64 = 0xab0a;

const O_CLOEXEC: i32 = 0o2000000;

#[derive(Debug, Clone)]
pub struct DeviceSpec {
    pub size_bytes: u64,
    pub block_size: u64,
    pub timeout_secs: u32,
    pub flags: u32,
}

impl Default for DeviceSpec {
    fn default() -> Self {
        Self {
            size_bytes: 0,
            block_size: NBD_BLOCK_SIZE as u64,
            timeout_secs: 30,
            flags: DEFAULT_SERVER_FLAGS,
        }
    }
}

impl DeviceSpec {
    fn validate(&self) -> Result<(), AppError> {
        if !(512..=65_536).contains(&self.block_size) || !self.block_size.is_power_of_two() {
            return Err(AppError::InvalidArgument(format!(
                "invalid NBD block size {}",
                self.block_size
            )));
        }
        if self.size_bytes == 0 || !self.size_bytes.is_multiple_of(self.block_size) {
            return Err(AppError::InvalidArgument(format!(
                "NBD device size {} is not a positive multiple of block size {}",
                self.size_bytes, self.block_size
            )));
        }
        if self.timeout_secs == 0 {
            return Err(AppError::InvalidArgument(
                "NBD device timeout must be positive".into(),
            ));
        }
        if self.flags & NBD_FLAG_HAS_FLAGS == 0 {
            return Err(AppError::InvalidArgument(
                "NBD device flags must include NBD_FLAG_HAS_FLAGS".into(),
            ));
        }
        Ok(())
    }
}

pub trait NbdDeviceBackend: Send + Sync {
    fn attach(&self, spec: DeviceSpec) -> Result<AttachedDevice, AppError>;
}

/// A configured device plus the userspace end of its kernel socket pair.
pub struct AttachedDevice {
    pub path: String,
    pub userspace: UnixStream,
    lease: DeviceLease,
}

impl std::fmt::Debug for AttachedDevice {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AttachedDevice")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl AttachedDevice {
    /// Splits transport and lifecycle so the server task can own the stream
    /// while the lease remains alive until the task ends.
    pub fn into_parts(self) -> (String, UnixStream, DeviceLease) {
        let Self {
            path,
            userspace,
            lease,
        } = self;
        (path, userspace, lease)
    }
}

/// Owns the device file and the `NBD_DO_IT` thread.
///
/// Dropping the lease disconnects the kernel client, joins the worker and
/// clears the socket. This is the single place that releases `/dev/nbdN`.
pub struct DeviceLease {
    syscalls: Arc<dyn NbdSyscalls>,
    path: String,
    file: Option<File>,
    _kernel_socket: Option<UnixStream>,
    kernel_thread: Option<JoinHandle<io::Result<()>>>,
    sock_set: bool,
}

impl DeviceLease {
    pub fn path(&self) -> &str {
        &self.path
    }

    fn detach_inner(&mut self) {
        let Some(file) = self.file.as_ref() else {
            return;
        };
        let fd = file.as_raw_fd();
        let _ = self.syscalls.ioctl(fd, NBD_DISCONNECT, 0);
        if let Some(thread) = self.kernel_thread.take() {
            match thread.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(
                    device = %self.path,
                    error = %error,
                    "NBD_DO_IT returned an error"
                ),
                Err(_) => tracing::warn!(
                    device = %self.path,
                    "NBD_DO_IT thread panicked"
                ),
            }
        }
        if self.sock_set {
            let _ = self.syscalls.ioctl(fd, NBD_CLEAR_SOCK, 0);
            self.sock_set = false;
        }
        self._kernel_socket.take();
        self.file.take();
        tracing::debug!(device = %self.path, "released NBD device");
    }
}

impl Drop for DeviceLease {
    fn drop(&mut self) {
        self.detach_inner();
    }
}

/// Intermediate state that clears the kernel socket on any early return.
struct PendingDevice {
    syscalls: Arc<dyn NbdSyscalls>,
    path: String,
    file: Option<File>,
    sock_set: bool,
}

impl PendingDevice {
    fn configure(&mut self, spec: &DeviceSpec) -> io::Result<()> {
        let file = self.file.as_ref().expect("pending device has a file");
        let fd = file.as_raw_fd();
        let blocks = spec.size_bytes / spec.block_size;
        self.syscalls.ioctl(fd, NBD_SET_BLKSIZE, spec.block_size)?;
        self.syscalls.ioctl(fd, NBD_SET_SIZE_BLOCKS, blocks)?;
        self.syscalls.ioctl(fd, NBD_SET_FLAGS, spec.flags as u64)?;
        self.syscalls
            .ioctl(fd, NBD_SET_TIMEOUT, spec.timeout_secs as u64)?;
        Ok(())
    }

    fn set_sock(&mut self, socket: &UnixStream) -> io::Result<()> {
        let file = self.file.as_ref().expect("pending device has a file");
        self.syscalls
            .ioctl(file.as_raw_fd(), NBD_SET_SOCK, socket.as_raw_fd() as u64)?;
        self.sock_set = true;
        Ok(())
    }

    fn into_lease(
        mut self,
        kernel_socket: UnixStream,
        kernel_thread: JoinHandle<io::Result<()>>,
    ) -> DeviceLease {
        let file = self.file.take();
        self.sock_set = false; // ownership moved to the lease
        DeviceLease {
            syscalls: Arc::clone(&self.syscalls),
            path: std::mem::take(&mut self.path),
            file,
            _kernel_socket: Some(kernel_socket),
            kernel_thread: Some(kernel_thread),
            sock_set: true,
        }
    }
}

impl Drop for PendingDevice {
    fn drop(&mut self) {
        if self.sock_set
            && let Some(file) = self.file.as_ref()
        {
            let _ = self.syscalls.ioctl(file.as_raw_fd(), NBD_CLEAR_SOCK, 0);
        }
    }
}

trait NbdSyscalls: Send + Sync {
    fn open(&self, path: &str) -> io::Result<File>;
    fn flock_exclusive(&self, fd: RawFd) -> io::Result<()>;
    fn ioctl(&self, fd: RawFd, request: u64, arg: u64) -> io::Result<()>;
    fn spawn_do_it(&self, fd: RawFd) -> io::Result<JoinHandle<io::Result<()>>>;
}

struct RealSyscalls;

impl NbdSyscalls for RealSyscalls {
    fn open(&self, path: &str) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(O_CLOEXEC)
            .open(path)
    }

    fn flock_exclusive(&self, fd: RawFd) -> io::Result<()> {
        let result = unsafe { nix::libc::flock(fd, nix::libc::LOCK_EX | nix::libc::LOCK_NB) };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn ioctl(&self, fd: RawFd, request: u64, arg: u64) -> io::Result<()> {
        let result = unsafe {
            nix::libc::ioctl(fd, request as nix::libc::c_ulong, arg as nix::libc::c_ulong)
        };
        if result >= 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn spawn_do_it(&self, fd: RawFd) -> io::Result<JoinHandle<io::Result<()>>> {
        std::thread::Builder::new()
            .name("ksp-nbd-do-it".to_string())
            .spawn(move || {
                let result = unsafe {
                    nix::libc::ioctl(fd, NBD_DO_IT as nix::libc::c_ulong, 0 as nix::libc::c_ulong)
                };
                if result >= 0 {
                    Ok(())
                } else {
                    Err(io::Error::last_os_error())
                }
            })
    }
}

/// Real backend that discovers `/dev/nbd*` and configures the kernel client.
pub struct LinuxNbdDeviceBackend {
    syscalls: Arc<dyn NbdSyscalls>,
    devices: Vec<String>,
}

impl LinuxNbdDeviceBackend {
    /// Fails closed when the kernel has no NBD devices, so an operator running
    /// with `KSP_DATA_PATH=nbd` learns about a missing module at startup.
    pub fn new() -> Result<Self, AppError> {
        let devices = discover_devices();
        if devices.is_empty() {
            return Err(AppError::Unavailable(
                "no /dev/nbd* devices found; load the nbd module and set nbds_max".into(),
            ));
        }
        tracing::info!(devices = ?devices, "NBD devices available");
        Ok(Self {
            syscalls: Arc::new(RealSyscalls),
            devices,
        })
    }

    #[cfg(test)]
    fn with_syscalls(syscalls: Arc<dyn NbdSyscalls>, devices: Vec<String>) -> Self {
        Self { syscalls, devices }
    }
}

impl NbdDeviceBackend for LinuxNbdDeviceBackend {
    fn attach(&self, spec: DeviceSpec) -> Result<AttachedDevice, AppError> {
        spec.validate()?;
        let (kernel_socket, userspace) = UnixStream::pair().map_err(|error| {
            AppError::Unavailable(format!("cannot create NBD socket pair: {error}"))
        })?;

        let mut last_error = String::new();
        for path in &self.devices {
            let file = match self.syscalls.open(path) {
                Ok(file) => file,
                Err(error) => {
                    last_error = format!("{path}: {error}");
                    continue;
                }
            };
            if let Err(error) = self.syscalls.flock_exclusive(file.as_raw_fd()) {
                last_error = format!("{path}: cannot lock device: {error}");
                continue;
            }

            let mut pending = PendingDevice {
                syscalls: Arc::clone(&self.syscalls),
                path: path.clone(),
                file: Some(file),
                sock_set: false,
            };
            if let Err(error) = pending.configure(&spec) {
                last_error = format!("{path}: cannot configure device: {error}");
                continue;
            }
            match pending.set_sock(&kernel_socket) {
                Ok(()) => {}
                Err(error)
                    if error.raw_os_error() == Some(nix::libc::EBUSY)
                        || error.raw_os_error() == Some(nix::libc::EAGAIN) =>
                {
                    last_error = format!("{path}: device is busy");
                    continue;
                }
                Err(error) => {
                    last_error = format!("{path}: cannot set NBD socket: {error}");
                    continue;
                }
            }

            let fd = pending.file.as_ref().expect("file is present").as_raw_fd();
            let thread = match self.syscalls.spawn_do_it(fd) {
                Ok(thread) => thread,
                Err(error) => {
                    // PendingDevice::drop clears the socket before the file is
                    // closed, so this partial failure does not leak the device.
                    last_error = format!("{path}: cannot start NBD_DO_IT: {error}");
                    continue;
                }
            };

            let lease = pending.into_lease(kernel_socket, thread);
            tracing::info!(
                device = %path,
                size_bytes = spec.size_bytes,
                "attached NBD device"
            );
            return Ok(AttachedDevice {
                path: path.clone(),
                userspace,
                lease,
            });
        }

        Err(AppError::Unavailable(format!(
            "no free NBD device could be attached: {last_error}"
        )))
    }
}

#[cfg(test)]
pub(crate) fn test_attached(
    path: &str,
    released: Arc<std::sync::atomic::AtomicUsize>,
) -> AttachedDevice {
    use std::sync::atomic::Ordering;

    struct CleanupSyscalls {
        released: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl NbdSyscalls for CleanupSyscalls {
        fn open(&self, _path: &str) -> io::Result<File> {
            tempfile::tempfile()
        }
        fn flock_exclusive(&self, _fd: RawFd) -> io::Result<()> {
            Ok(())
        }
        fn ioctl(&self, _fd: RawFd, request: u64, _arg: u64) -> io::Result<()> {
            if request == NBD_CLEAR_SOCK {
                self.released.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }
        fn spawn_do_it(&self, _fd: RawFd) -> io::Result<JoinHandle<io::Result<()>>> {
            Ok(std::thread::spawn(|| Ok(())))
        }
    }

    let (kernel, userspace) = UnixStream::pair().unwrap();
    let lease = DeviceLease {
        syscalls: Arc::new(CleanupSyscalls { released }),
        path: path.to_string(),
        file: Some(tempfile::tempfile().unwrap()),
        _kernel_socket: Some(kernel),
        kernel_thread: None,
        sock_set: true,
    };
    AttachedDevice {
        path: path.to_string(),
        userspace,
        lease,
    }
}

fn discover_devices() -> Vec<String> {
    let mut indices = Vec::new();
    if let Ok(entries) = std::fs::read_dir("/sys/block") {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(index) = name
                .strip_prefix("nbd")
                .and_then(|suffix| suffix.parse::<u32>().ok())
            {
                indices.push(index);
            }
        }
    }
    if indices.is_empty() {
        for index in 0..64u32 {
            let path = format!("/dev/nbd{index}");
            if Path::new(&path).exists() {
                indices.push(index);
            }
        }
    }
    indices.sort_unstable();
    indices.dedup();
    indices
        .into_iter()
        .map(|index| format!("/dev/nbd{index}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Default)]
    struct FakeSyscalls {
        calls: Mutex<Vec<(u64, u64)>>,
        fail_request: Mutex<Option<u64>>,
        fail_spawn: AtomicBool,
        busy_set_sock: AtomicUsize,
        set_sock_attempts: AtomicUsize,
    }

    impl FakeSyscalls {
        fn calls(&self) -> Vec<u64> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .map(|(request, _)| *request)
                .collect()
        }

        fn count(&self, request: u64) -> usize {
            self.calls().iter().filter(|req| **req == request).count()
        }
    }

    impl NbdSyscalls for FakeSyscalls {
        fn open(&self, _path: &str) -> io::Result<File> {
            tempfile::tempfile()
        }

        fn flock_exclusive(&self, _fd: RawFd) -> io::Result<()> {
            Ok(())
        }

        fn ioctl(&self, _fd: RawFd, request: u64, arg: u64) -> io::Result<()> {
            self.calls.lock().unwrap().push((request, arg));
            if self.fail_request.lock().unwrap().as_ref() == Some(&request) {
                return Err(io::Error::from_raw_os_error(nix::libc::EIO));
            }
            if request == NBD_SET_SOCK {
                let attempt = self.set_sock_attempts.fetch_add(1, Ordering::SeqCst);
                if attempt < self.busy_set_sock.load(Ordering::SeqCst) {
                    return Err(io::Error::from_raw_os_error(nix::libc::EBUSY));
                }
            }
            Ok(())
        }

        fn spawn_do_it(&self, _fd: RawFd) -> io::Result<JoinHandle<io::Result<()>>> {
            if self.fail_spawn.load(Ordering::SeqCst) {
                return Err(io::Error::other("injected spawn failure"));
            }
            Ok(std::thread::spawn(|| Ok(())))
        }
    }

    fn spec() -> DeviceSpec {
        DeviceSpec {
            size_bytes: 8192,
            block_size: 4096,
            timeout_secs: 30,
            flags: DEFAULT_SERVER_FLAGS,
        }
    }

    #[test]
    fn attach_configures_device_and_drop_releases_it() {
        let syscalls = Arc::new(FakeSyscalls::default());
        let backend = LinuxNbdDeviceBackend::with_syscalls(
            Arc::clone(&syscalls) as Arc<dyn NbdSyscalls>,
            vec!["/dev/nbd0".into()],
        );
        let attached = backend.attach(spec()).unwrap();
        assert_eq!(attached.path, "/dev/nbd0");
        let (path, userspace, lease) = attached.into_parts();
        assert_eq!(path, "/dev/nbd0");
        drop(userspace);
        drop(lease);

        let calls = syscalls.calls();
        assert!(calls.contains(&NBD_SET_BLKSIZE));
        assert!(calls.contains(&NBD_SET_SIZE_BLOCKS));
        assert!(calls.contains(&NBD_SET_FLAGS));
        assert!(calls.contains(&NBD_SET_TIMEOUT));
        assert!(calls.contains(&NBD_SET_SOCK));
        assert!(calls.contains(&NBD_DISCONNECT));
        assert!(calls.contains(&NBD_CLEAR_SOCK));
        let size_arg = syscalls
            .calls
            .lock()
            .unwrap()
            .iter()
            .find(|(request, _)| *request == NBD_SET_SIZE_BLOCKS)
            .map(|(_, arg)| *arg)
            .unwrap();
        assert_eq!(size_arg, 2);
    }

    #[test]
    fn busy_device_falls_through_to_the_next_one() {
        let syscalls = Arc::new(FakeSyscalls::default());
        syscalls.busy_set_sock.store(1, Ordering::SeqCst);
        let backend = LinuxNbdDeviceBackend::with_syscalls(
            Arc::clone(&syscalls) as Arc<dyn NbdSyscalls>,
            vec!["/dev/nbd0".into(), "/dev/nbd1".into()],
        );
        let attached = backend.attach(spec()).unwrap();
        assert_eq!(attached.path, "/dev/nbd1");
        assert_eq!(syscalls.count(NBD_SET_SOCK), 2);
    }

    #[test]
    fn do_it_spawn_failure_clears_the_socket() {
        let syscalls = Arc::new(FakeSyscalls::default());
        syscalls.fail_spawn.store(true, Ordering::SeqCst);
        let backend = LinuxNbdDeviceBackend::with_syscalls(
            Arc::clone(&syscalls) as Arc<dyn NbdSyscalls>,
            vec!["/dev/nbd0".into()],
        );
        let error = backend.attach(spec()).unwrap_err();
        assert!(matches!(error, AppError::Unavailable(_)));
        assert_eq!(syscalls.count(NBD_SET_SOCK), 1);
        assert!(syscalls.count(NBD_CLEAR_SOCK) >= 1);
        assert_eq!(syscalls.count(NBD_DISCONNECT), 0);
    }

    #[test]
    fn configuration_failure_never_installs_the_socket() {
        let syscalls = Arc::new(FakeSyscalls::default());
        *syscalls.fail_request.lock().unwrap() = Some(NBD_SET_SIZE_BLOCKS);
        let backend = LinuxNbdDeviceBackend::with_syscalls(
            Arc::clone(&syscalls) as Arc<dyn NbdSyscalls>,
            vec!["/dev/nbd0".into()],
        );
        assert!(backend.attach(spec()).is_err());
        assert_eq!(syscalls.count(NBD_SET_SOCK), 0);
        assert_eq!(syscalls.count(NBD_CLEAR_SOCK), 0);
    }

    #[test]
    fn invalid_spec_is_rejected_before_any_device_is_opened() {
        let syscalls = Arc::new(FakeSyscalls::default());
        let backend = LinuxNbdDeviceBackend::with_syscalls(
            Arc::clone(&syscalls) as Arc<dyn NbdSyscalls>,
            vec!["/dev/nbd0".into()],
        );
        let mut invalid = spec();
        invalid.size_bytes = 4097;
        assert!(backend.attach(invalid).is_err());
        assert!(syscalls.calls().is_empty());

        let mut invalid = spec();
        invalid.block_size = 3000;
        assert!(backend.attach(invalid).is_err());
        assert!(syscalls.calls().is_empty());
    }

    #[test]
    fn no_devices_is_an_error() {
        let syscalls = Arc::new(FakeSyscalls::default());
        let backend =
            LinuxNbdDeviceBackend::with_syscalls(syscalls as Arc<dyn NbdSyscalls>, Vec::new());
        let error = backend.attach(spec()).unwrap_err();
        assert!(error.to_string().contains("no free NBD device"));
    }
}
