use std::io;
use std::path::Path;
use std::process::Command;

use rfuse3::raw::{MountHandle, Session};
use rfuse3::MountOptions;
use tracing::{info, warn};

use crate::fs::DriveFuseFs;

/// Inspects `/proc/self/mountinfo` content to detect if `target` is currently mounted.
pub fn is_mounted_in_mountinfo(mountinfo: &str, target: &Path) -> bool {
    let target_str = target.to_string_lossy();
    let escaped_target = target_str.replace(' ', "\\040");
    for line in mountinfo.lines() {
        let mut fields = line.split_whitespace();
        // Field 5 (0-indexed 4) in /proc/self/mountinfo is the mount point
        if let Some(mp) = fields.nth(4) {
            if mp == escaped_target || mp == target_str {
                return true;
            }
        }
    }
    false
}

/// Checks `/proc/self/mountinfo` (or ENOTCONN stat error) for a stale FUSE mount left
/// behind by a crash/SIGKILL and cleans it up with `fusermount3 -uz` before remounting (Spec §9.2).
pub fn recover_stale_mount(mount_path: &Path) -> io::Result<()> {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    let stat_enotconn = matches!(
        std::fs::metadata(mount_path),
        Err(ref e) if e.raw_os_error() == Some(libc::ENOTCONN)
    );

    if stat_enotconn || is_mounted_in_mountinfo(&mountinfo, mount_path) {
        warn!(path = %mount_path.display(), "detected stale FUSE mountpoint; running fusermount3 -uz");
        unmount_path(mount_path, true)?;
    }
    Ok(())
}

/// Unmounts a FUSE3 mountpoint via `fusermount3 -u` (or `-uz` when `lazy = true`).
pub fn unmount_path(mount_path: &Path, lazy: bool) -> io::Result<()> {
    let flag = if lazy { "-uz" } else { "-u" };
    let status = Command::new("fusermount3")
        .arg(flag)
        .arg(mount_path)
        .status()?;
    if !status.success() {
        return Err(io::Error::new(
            io::ErrorKind::Other,
            format!("fusermount3 {flag} {} exited with {status}", mount_path.display()),
        ));
    }
    Ok(())
}

/// Mounts `DriveFuseFs` unprivileged via `fusermount3` with `readdirplus` enabled (Spec §4.2).
pub async fn mount_stream_fs(fs: DriveFuseFs, mount_path: &Path) -> io::Result<MountHandle> {
    recover_stale_mount(mount_path)?;
    std::fs::create_dir_all(mount_path)?;

    let uid = unsafe { libc::getuid() };
    let gid = unsafe { libc::getgid() };

    let mut options = MountOptions::default();
    options
        .fs_name("gdrive-omarchy")
        .uid(uid)
        .gid(gid)
        .allow_other(false)
        .default_permissions(true)
        .read_only(false)
        .force_readdir_plus(true);

    info!(path = %mount_path.display(), "mounting read-write rfuse3 Google Drive stream");
    let session = Session::new(options).with_workers(4, 64);
    session.mount_with_unprivileged(fs, mount_path).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_mountpoints_in_proc_mountinfo() {
        let sample = "\
36 35 0:31 / /home/jason/GoogleDrive/alex@gmail.com rw,nosuid,nodev - fuse.gdrive-omarchy gdrive-omarchy rw
37 35 0:32 / /home/jason/My\\040Drive rw - fuse.gdrive-omarchy gdrive-omarchy rw
";
        assert!(is_mounted_in_mountinfo(
            sample,
            Path::new("/home/jason/GoogleDrive/alex@gmail.com")
        ));
        assert!(is_mounted_in_mountinfo(
            sample,
            Path::new("/home/jason/My Drive")
        ));
        assert!(!is_mounted_in_mountinfo(
            sample,
            Path::new("/home/jason/GoogleDrive/other@gmail.com")
        ));
    }
}
