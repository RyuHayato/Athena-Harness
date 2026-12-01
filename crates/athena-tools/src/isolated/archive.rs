//! Bounded regular-file archives. Guest archives are never extracted on the host.
use super::{IsolatedError, Result, SeedPolicy};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::Read,
    path::{Component, Path},
};
pub(super) const ARCHIVE_LIMIT: usize = 32 * 1024 * 1024;
const ENTRY_LIMIT: usize = 4096;
pub(super) struct Entry {
    pub name: String,
    pub bytes: Vec<u8>,
    pub directory: bool,
    pub executable: bool,
}

fn bad(message: &str) -> IsolatedError {
    IsolatedError::Unavailable(format!("unsafe or unsupported archive: {message}"))
}
pub(super) fn relative(raw: &str) -> Result<String> {
    let raw = raw.trim_end_matches('/');
    let raw = raw.strip_prefix("./").unwrap_or(raw);
    if raw.is_empty() || raw == "." {
        return Ok(String::new());
    }
    if raw.contains(['\\', '\0', ':']) || raw.chars().any(char::is_control) {
        return Err(bad("invalid path characters"));
    }
    let path = Path::new(raw);
    if path.is_absolute()
        || path
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err(bad("path is not strictly relative"));
    }
    for component in raw.split('/') {
        if component.is_empty()
            || matches!(component, "." | "..")
            || component.ends_with(['.', ' '])
        {
            return Err(bad("ambiguous component"));
        }
        let stem = component
            .split('.')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
        if matches!(stem.as_str(), "con" | "prn" | "aux" | "nul")
            || (stem.len() == 4
                && (stem.starts_with("com") || stem.starts_with("lpt"))
                && stem.as_bytes()[3].is_ascii_digit())
        {
            return Err(bad("device path"));
        }
    }
    Ok(raw.to_owned())
}
fn excluded(name: &str) -> bool {
    name.split('/').any(|part| {
        let p = part.to_ascii_lowercase();
        matches!(
            p.as_str(),
            ".git"
                | ".harness"
                | ".athena"
                | ".ssh"
                | ".aws"
                | ".azure"
                | ".config"
                | ".gnupg"
                | ".npmrc"
                | ".pypirc"
                | "credentials"
                | "secrets"
        ) || p == ".env"
            || p.starts_with(".env.")
            || p.ends_with(".pem")
            || p.ends_with(".key")
    })
}

fn ordinary(metadata: &std::fs::Metadata, directory: bool) -> Result<()> {
    if metadata.file_type().is_symlink()
        || (directory && !metadata.is_dir())
        || (!directory && !metadata.is_file())
    {
        return Err(bad("links and special files are not allowed"));
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return Err(bad("reparse point"));
        }
    }
    Ok(())
}
pub(super) fn validate_directory(path: &Path) -> Result<()> {
    for ancestor in path.ancestors() {
        ordinary(&std::fs::symlink_metadata(ancestor)?, true)?;
    }
    Ok(())
}

#[cfg(windows)]
fn open_directory(path: &Path) -> Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    let f = OpenOptions::new()
        .read(true)
        .share_mode(1)
        .custom_flags(0x02000000 | 0x00200000)
        .open(path)?;
    ordinary(&f.metadata()?, true)?;
    Ok(f)
}
#[cfg(not(windows))]
fn open_directory(path: &Path) -> Result<File> {
    let mut o = OpenOptions::new();
    o.read(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.custom_flags(0x20000 | 0x10000);
    }
    let f = o.open(path)?;
    ordinary(&f.metadata()?, true)?;
    Ok(f)
}

fn single_link(file: &File) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if file.metadata()?.nlink() != 1 {
            return Err(bad("multiple hard links"));
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        #[repr(C)]
        struct Info {
            attributes: u32,
            created: [u32; 2],
            accessed: [u32; 2],
            written: [u32; 2],
            volume: u32,
            high: u32,
            low: u32,
            links: u32,
            index_high: u32,
            index_low: u32,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetFileInformationByHandle(handle: *mut std::ffi::c_void, info: *mut Info) -> i32;
        }
        let mut info: Info = unsafe { std::mem::zeroed() };
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if info.links != 1 {
            return Err(bad("multiple hard links"));
        }
    }
    Ok(())
}
pub(super) fn validate_regular(file: &File) -> Result<()> {
    ordinary(&file.metadata()?, false)?;
    single_link(file)
}

fn direct_file(path: &Path) -> Result<File> {
    ordinary(&std::fs::symlink_metadata(path)?, false)?;
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(1).custom_flags(0x00200000);
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(0x20000 | 0x800);
    }
    let file = options.open(path)?;
    ordinary(&file.metadata()?, false)?;
    single_link(&file)?;
    Ok(file)
}
pub(super) fn regular_file(path: &Path) -> Result<File> {
    let parent = path.parent().ok_or_else(|| bad("file has no parent"))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| bad("invalid file name"))?;
    let (file, _guards) = selected_file(parent, name)?;
    Ok(file)
}
#[cfg(windows)]
fn final_path_matches(file: &File, expected: &Path) -> Result<()> {
    use std::os::windows::io::AsRawHandle;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetFinalPathNameByHandleW(
            h: *mut std::ffi::c_void,
            path: *mut u16,
            len: u32,
            flags: u32,
        ) -> u32;
    }
    let mut buffer = vec![0u16; 32768];
    let n = unsafe {
        GetFinalPathNameByHandleW(
            file.as_raw_handle(),
            buffer.as_mut_ptr(),
            buffer.len() as u32,
            0,
        )
    };
    if n == 0 || n as usize >= buffer.len() {
        return Err(bad("opened handle path unavailable"));
    }
    let actual = String::from_utf16(&buffer[..n as usize])
        .map_err(|_| bad("opened handle path encoding"))?;
    let normalized = |s: &str| {
        s.strip_prefix(r"\\?\")
            .unwrap_or(s)
            .trim_end_matches('\\')
            .to_lowercase()
    };
    if normalized(&actual) != normalized(&expected.to_string_lossy()) {
        return Err(bad("opened handle does not match intended path"));
    }
    Ok(())
}

// Windows directory handles exclude rename/delete/write while the source is read.
// Linux uses openat(O_NOFOLLOW) for every component, keeping parent descriptors.
fn selected_file(root: &Path, name: &str) -> Result<(File, Vec<File>)> {
    #[cfg(windows)]
    {
        let mut guards = Vec::new();
        let mut ancestors = root.ancestors().collect::<Vec<_>>();
        ancestors.reverse();
        for ancestor in ancestors {
            let f = open_directory(ancestor)?;
            final_path_matches(&f, ancestor)?;
            guards.push(f);
        }
        let mut path = root.to_owned();
        let components = name.split('/').collect::<Vec<_>>();
        for part in &components[..components.len() - 1] {
            path.push(part);
            let f = open_directory(&path)?;
            final_path_matches(&f, &path)?;
            guards.push(f);
        }
        path.push(components.last().unwrap());
        let file = direct_file(&path)?;
        final_path_matches(&file, &path)?;
        Ok((file, guards))
    }
    #[cfg(target_os = "linux")]
    {
        use std::{
            ffi::CString,
            os::fd::{AsRawFd, FromRawFd},
        };
        unsafe extern "C" {
            fn openat(fd: i32, path: *const std::ffi::c_char, flags: i32, ...) -> i32;
        }
        if !root.is_absolute() {
            return Err(bad("source root must be absolute"));
        }
        // Pin / first, then resolve every root and selected component relative
        // to held descriptors. A concurrent root/ancestor symlink swap cannot
        // redirect an already opened parent descriptor.
        let mut guards = vec![open_directory(Path::new("/"))?];
        let mut parts = Vec::new();
        for c in root.components() {
            match c {
                Component::Normal(n) => {
                    parts.push(n.to_str().ok_or_else(|| bad("non-UTF8 root component"))?)
                }
                Component::RootDir => {}
                _ => return Err(bad("unsupported root component")),
            }
        }
        let root_count = parts.len();
        parts.extend(name.split('/'));
        for (i, part) in parts.iter().enumerate() {
            let name = CString::new(*part).map_err(|_| bad("NUL"))?;
            let directory = i < root_count || i + 1 != parts.len();
            let flags = 0x20000 | 0x80000 | if directory { 0x10000 } else { 0x800 };
            let fd = unsafe { openat(guards.last().unwrap().as_raw_fd(), name.as_ptr(), flags) };
            if fd < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            let f = unsafe { File::from_raw_fd(fd) };
            ordinary(&f.metadata()?, directory)?;
            if !directory {
                single_link(&f)?;
                return Ok((f, guards));
            }
            guards.push(f);
        }
        unreachable!()
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = (root, name);
        Err(bad(
            "safe selected-file opening unavailable on this platform",
        ))
    }
}

pub(super) fn seed(root: &Path, policy: &SeedPolicy) -> Result<Vec<u8>> {
    validate_directory(root)?;
    let mut entries = Vec::new();
    let mut dirs = BTreeSet::new();
    let mut names = BTreeSet::new();
    let mut total = 0;
    let SeedPolicy::Selected(paths) = policy else {
        return encode(&[]);
    };
    if paths.len() > ENTRY_LIMIT {
        return Err(bad("too many selected files"));
    }
    for path in paths {
        let name = relative(path)?;
        if name.is_empty() || excluded(&name) || !names.insert(name.to_lowercase()) {
            return Err(bad("excluded, duplicate or empty source path"));
        }
        let (mut file, _guards) = selected_file(root, &name)?;
        if file.metadata()?.len() > ARCHIVE_LIMIT as u64 {
            return Err(bad("file exceeds byte limit"));
        }
        let mut data = Vec::new();
        (&mut file)
            .take((ARCHIVE_LIMIT + 1) as u64)
            .read_to_end(&mut data)?;
        total += data.len();
        if total > ARCHIVE_LIMIT {
            return Err(bad("seed exceeds byte limit"));
        }
        let mut parent = Path::new(&name).parent();
        while let Some(p) = parent {
            if !p.as_os_str().is_empty() {
                dirs.insert(p.to_string_lossy().replace('\\', "/"));
            }
            parent = p.parent();
        }
        #[cfg(unix)]
        let executable = {
            use std::os::unix::fs::PermissionsExt;
            file.metadata()?.permissions().mode() & 0o111 != 0
        };
        #[cfg(not(unix))]
        let executable = false;
        entries.push(Entry {
            name,
            bytes: data,
            directory: false,
            executable,
        });
    }
    let mut all = dirs
        .into_iter()
        .map(|name| Entry {
            name,
            bytes: vec![],
            directory: true,
            executable: false,
        })
        .collect::<Vec<_>>();
    all.extend(entries);
    encode(&all)
}

fn octal(target: &mut [u8], value: usize) -> Result<()> {
    let s = format!("{value:o}");
    if s.len() + 1 > target.len() {
        return Err(bad("numeric overflow"));
    }
    target.fill(b'0');
    let offset = target.len() - 1 - s.len();
    target[offset..offset + s.len()].copy_from_slice(s.as_bytes());
    target[target.len() - 1] = 0;
    Ok(())
}
pub(super) fn encode(entries: &[Entry]) -> Result<Vec<u8>> {
    if entries.len() > ENTRY_LIMIT {
        return Err(bad("entry limit"));
    }
    let mut out = Vec::new();
    for e in entries {
        let name = relative(&e.name)?;
        if name.is_empty() {
            continue;
        }
        let mut h = [0_u8; 512];
        let (prefix, leaf) = if name.len() <= 100 {
            ("", name.as_str())
        } else {
            name.rsplit_once('/')
                .filter(|(p, n)| p.len() <= 155 && n.len() <= 100)
                .ok_or_else(|| bad("path exceeds ustar limits"))?
        };
        h[..leaf.len()].copy_from_slice(leaf.as_bytes());
        h[345..345 + prefix.len()].copy_from_slice(prefix.as_bytes());
        octal(
            &mut h[100..108],
            if e.directory || e.executable {
                0o755
            } else {
                0o644
            },
        )?;
        octal(&mut h[108..116], 1000)?;
        octal(&mut h[116..124], 1000)?;
        octal(
            &mut h[124..136],
            if e.directory { 0 } else { e.bytes.len() },
        )?;
        octal(&mut h[136..148], 0)?;
        h[148..156].fill(b' ');
        h[156] = if e.directory { b'5' } else { b'0' };
        h[257..263].copy_from_slice(b"ustar\0");
        h[263..265].copy_from_slice(b"00");
        let sum: usize = h.iter().map(|n| *n as usize).sum();
        let checksum = format!("{sum:06o}\0 ");
        h[148..156].copy_from_slice(checksum.as_bytes());
        out.extend_from_slice(&h);
        if !e.directory {
            out.extend_from_slice(&e.bytes);
            out.resize(out.len().div_ceil(512) * 512, 0);
        }
        if out.len() + 1024 > ARCHIVE_LIMIT {
            return Err(bad("archive byte limit"));
        }
    }
    out.resize(out.len() + 1024, 0);
    Ok(out)
}
fn number(bytes: &[u8]) -> Result<usize> {
    let s = std::str::from_utf8(bytes)
        .map_err(|_| bad("non-octal number"))?
        .trim_matches(['\0', ' ']);
    if s.is_empty() {
        Ok(0)
    } else {
        usize::from_str_radix(s, 8).map_err(|_| bad("invalid numeric field"))
    }
}
fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes.split(|b| *b == 0).next().unwrap_or_default())
        .map_err(|_| bad("non-UTF8 path"))
}
pub(super) fn normalize(bytes: &[u8]) -> Result<Vec<u8>> {
    if bytes.len() > ARCHIVE_LIMIT || !bytes.len().is_multiple_of(512) {
        return Err(bad("invalid archive size"));
    }
    let mut offset = 0;
    let mut entries = Vec::new();
    let mut names = BTreeMap::new();
    let mut pending_path = None;
    let mut pending_pax = false;
    while offset + 512 <= bytes.len() {
        let h = &bytes[offset..offset + 512];
        offset += 512;
        if h.iter().all(|b| *b == 0) {
            if pending_pax {
                return Err(bad("dangling pax metadata"));
            }
            if bytes[offset..].iter().any(|b| *b != 0) {
                return Err(bad("data after archive terminator"));
            }
            return encode(&entries);
        }
        let checksum = number(&h[148..156])?;
        let actual: usize = h
            .iter()
            .enumerate()
            .map(|(i, b)| {
                if (148..156).contains(&i) {
                    32
                } else {
                    *b as usize
                }
            })
            .sum();
        if checksum != actual || &h[257..262] != b"ustar" {
            return Err(bad("header checksum or format"));
        }
        let size = number(&h[124..136])?;
        let end = offset
            .checked_add(size)
            .ok_or_else(|| bad("size overflow"))?;
        if end > bytes.len() {
            return Err(bad("truncated file"));
        }
        let content = &bytes[offset..end];
        offset = end.div_ceil(512) * 512;
        if h[156] == b'x' {
            if pending_pax || size > 8192 {
                return Err(bad("oversized or chained pax header"));
            }
            pending_pax = true;
            let mut p = 0;
            while p < content.len() {
                let space = content[p..]
                    .iter()
                    .position(|b| *b == b' ')
                    .ok_or_else(|| bad("pax length"))?
                    + p;
                let len = std::str::from_utf8(&content[p..space])
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    .filter(|n| *n > space - p + 2 && *n <= content.len() - p)
                    .ok_or_else(|| bad("pax record"))?;
                let record = std::str::from_utf8(&content[space + 1..p + len - 1])
                    .map_err(|_| bad("pax UTF8"))?;
                if content[p + len - 1] != b'\n' {
                    return Err(bad("pax newline"));
                }
                let (key, value) = record.split_once('=').ok_or_else(|| bad("pax key"))?;
                match key {
                    "path" => {
                        if pending_path.replace(value.to_owned()).is_some() {
                            return Err(bad("duplicate pax path"));
                        }
                    }
                    "mtime" | "atime" | "ctime" | "uid" | "gid" | "uname" | "gname" => {}
                    _ => return Err(bad("unsupported pax attribute")),
                }
                p += len;
            }
            continue;
        }
        let base = text(&h[..100])?;
        let prefix = text(&h[345..500])?;
        let full = if prefix.is_empty() {
            base.to_owned()
        } else {
            format!("{prefix}/{base}")
        };
        let name = relative(&pending_path.take().unwrap_or(full))?;
        pending_pax = false;
        let directory = match h[156] {
            b'5' => true,
            0 | b'0' => false,
            _ => return Err(bad("links, devices and special entries are forbidden")),
        };
        if directory && size != 0 {
            return Err(bad("nonempty directory"));
        }
        if name.is_empty() {
            if !directory {
                return Err(bad("root file"));
            }
            continue;
        }
        let lower = name.to_lowercase();
        if names.insert(lower.clone(), directory).is_some() {
            return Err(bad("duplicate normalized path"));
        }
        for (other, is_dir) in &names {
            if (lower.starts_with(&format!("{other}/")) && !*is_dir)
                || (!directory && other.starts_with(&format!("{lower}/")))
            {
                return Err(bad("file used as archive directory"));
            }
        }
        if entries.len() >= ENTRY_LIMIT {
            return Err(bad("entry limit"));
        }
        entries.push(Entry {
            name,
            bytes: content.to_vec(),
            directory,
            executable: number(&h[100..108])? & 0o111 != 0,
        });
    }
    Err(bad("missing terminator"))
}
#[cfg(test)]
mod handle_tests {
    use super::*;
    #[test]
    fn opened_source_handles_remain_bound_to_selected_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("source");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("source.txt"), b"original").unwrap();
        let root = root.canonicalize().unwrap();
        let (mut file, _guards) = selected_file(&root, "source.txt").unwrap();
        #[cfg(windows)]
        {
            assert!(std::fs::rename(root.join("source.txt"), root.join("moved.txt")).is_err());
            assert!(std::fs::rename(&root, root.with_file_name("moved-source")).is_err());
        }
        #[cfg(target_os = "linux")]
        {
            let moved = root.with_file_name("moved-source");
            std::fs::rename(&root, &moved).unwrap();
            let other = temp.path().join("other");
            std::fs::create_dir(&other).unwrap();
            std::fs::write(other.join("source.txt"), b"foreign").unwrap();
            std::os::unix::fs::symlink(&other, &root).unwrap();
            assert!(selected_file(&root, "source.txt").is_err());
        }
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"original");
    }
}
