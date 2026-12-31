//! Private UDS. One persistent controller, authenticated short RPCs and
//! independent output sockets, so a slow tab can't stall another stream.
use crate::{InterruptKind, Lease, MuxError, Result};
use axon_proto::{
    address::{InstanceId, validate_id},
    term_frame::{HEADER_LEN, TermFrame},
    v2::{SHIM_PROTOCOL_MAX_VERSION, SHIM_PROTOCOL_VERSION, ShimHandshake},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs, io,
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, MetadataExt},
    },
    path::{Path, PathBuf},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
use uuid::Uuid;

pub const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
pub const MAX_CONTROL: usize = 4 * 1024 * 1024;
// JSON encodes each byte as up to three digits and a comma. Leave space
// for the RPC envelope, controller token and bounded instance ID.
const MAX_CONTROL_INPUT: usize = (MAX_CONTROL - 1024) / 4;

pub fn check_control_input(bytes: &[u8]) -> Result<()> {
    if bytes.is_empty() || bytes.len() > MAX_CONTROL_INPUT {
        return reject("invalid control input length");
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub enum Request {
    Control(ShimHandshake),
    Call(Uuid, Action),
}
#[derive(Serialize, Deserialize)]
pub enum Action {
    Subscribe,
    SetPaused(Uuid, bool),
    Interactive(Uuid, Lease),
    ControlInput(InstanceId, Vec<u8>),
    Interrupt(InterruptKind),
    Dispatch(InstanceId, String, std::time::Duration),
    Capture(usize, bool),
    Inspect,
    Kill(InstanceId, std::time::Duration),
    /// From `SHIM_PROTOCOL_TERMINAL` on: whether the terminal is raw, and
    /// `TermModes`. Without them `Inspect` would read all processes, too.
    Terminal,
}
#[derive(Serialize, Deserialize)]
pub enum Barrier {
    Paste,
    Submit,
}

pub fn reject<T>(reason: &str) -> Result<T> {
    Err(MuxError::Rejected(reason.into()))
}

pub fn private_dir(dir: &Path) -> Result<()> {
    if !dir.is_absolute() {
        return reject("absolute shim directory required");
    }
    fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(dir)?;
    let meta = fs::symlink_metadata(dir)?;
    if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o7777 != 0o700 {
        return reject("shim directory must be private (0700) and owned by effective uid");
    }
    Ok(())
}

pub fn socket_path(dir: &Path, pane: &str) -> Result<PathBuf> {
    validate_id(pane)?;
    let path = dir.join(format!("{pane}.sock"));
    let limit = if cfg!(target_os = "macos") { 104 } else { 108 };
    if path.as_os_str().as_bytes().len() >= limit {
        return reject("shim socket exceeds sun_path");
    }
    Ok(path)
}
pub fn exit_path(dir: &Path, pane: &str, id: &InstanceId) -> Result<PathBuf> {
    validate_id(pane)?;
    Ok(dir.join(format!("{pane}.{id}.exit")))
}

/// After handshake the control socket carries no further data. Check the
/// kernel directly so an EOF revokes authority even before async notification.
pub fn connected(fd: &impl std::os::fd::AsRawFd) -> bool {
    let mut byte = 0u8;
    // SAFETY: the owned descriptor is live, and byte has exactly one
    // writable byte. EOF, unexpected data and errors all revoke access.
    let n = unsafe {
        libc::recv(
            fd.as_raw_fd(),
            (&mut byte as *mut u8).cast(),
            1,
            libc::MSG_DONTWAIT | libc::MSG_PEEK,
        )
    };
    n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::WouldBlock
}

pub fn check_peer(s: &UnixStream) -> Result<()> {
    #[cfg(target_os = "linux")]
    let uid = s.peer_cred()?.uid();
    #[cfg(target_os = "macos")]
    let uid = {
        use std::os::fd::AsRawFd;
        let (mut user, mut group) = (0, 0);
        if unsafe { libc::getpeereid(s.as_raw_fd(), &mut user, &mut group) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        user
    };
    if uid != unsafe { libc::geteuid() } {
        return reject("unexpected peer uid");
    }
    Ok(())
}

pub fn compatible(h: &ShimHandshake) -> bool {
    h.validate().is_ok()
        && h.min_protocol_version <= SHIM_PROTOCOL_MAX_VERSION
        && h.max_protocol_version >= SHIM_PROTOCOL_VERSION
        && !h.boot_id.is_empty()
        && h.boot_id == crate::boot_id()
}

pub fn negotiated_protocol(h: &ShimHandshake) -> u16 {
    h.max_protocol_version.min(SHIM_PROTOCOL_MAX_VERSION)
}

pub async fn send<T: Serialize>(s: &mut UnixStream, value: &T) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > MAX_CONTROL {
        return reject("control packet too large");
    }
    s.write_u32(bytes.len() as u32).await?;
    s.write_all(&bytes).await?;
    Ok(())
}
pub async fn receive<T: DeserializeOwned>(s: &mut UnixStream) -> Result<T> {
    let n = s.read_u32().await? as usize;
    if n > MAX_CONTROL {
        return reject("control packet too large");
    }
    let mut bytes = vec![0; n];
    s.read_exact(&mut bytes).await?;
    Ok(serde_json::from_slice(&bytes)?)
}
pub async fn read_frame(s: &mut UnixStream) -> Result<TermFrame> {
    let mut header = [0; HEADER_LEN];
    s.read_exact(&mut header).await?;
    let h = TermFrame::decode_header(&header)?;
    let mut bytes = header.to_vec();
    bytes.resize(HEADER_LEN + h.payload_len as usize, 0);
    s.read_exact(&mut bytes[HEADER_LEN..]).await?;
    Ok(TermFrame::decode(&bytes)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_input_bound_fits_worst_case_rpc() {
        let id = InstanceId::new("x".repeat(axon_proto::address::MAX_ID_LEN)).unwrap();
        let mut bytes = vec![255; MAX_CONTROL_INPUT + 1];
        assert!(check_control_input(&bytes).is_err());
        bytes.pop();
        check_control_input(&bytes).unwrap();
        let request = Request::Call(Uuid::new_v4(), Action::ControlInput(id, bytes));
        assert!(serde_json::to_vec(&request).unwrap().len() <= MAX_CONTROL);
    }

    #[test]
    fn socket_limit_includes_directory_suffix_and_nul() {
        let limit = if cfg!(target_os = "macos") { 104 } else { 108 };
        let dir = PathBuf::from(format!("/{}", "a".repeat(limit - 10)));
        assert_eq!(
            socket_path(&dir, "ab").unwrap().as_os_str().len(),
            limit - 1
        );
        assert!(socket_path(&dir, "abc").is_err());
        assert!(socket_path(&dir, "../p").is_err());
    }
}
