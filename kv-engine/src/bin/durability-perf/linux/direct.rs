use super::*;
const ALIGN: usize = 4096;

pub(super) struct Buffer {
    storage: Vec<u8>,
    start: usize,
}
impl Buffer {
    pub(super) fn new(size: usize) -> Self {
        let mut storage = vec![0; size + ALIGN];
        let start = storage.as_ptr().align_offset(ALIGN);
        storage.truncate(start + size);
        Self { storage, start }
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.storage[self.start..]
    }

    pub(super) fn prepare(&mut self, offset: u64) {
        let bytes = &mut self.storage[self.start..];
        let id = offset / bytes.len() as u64;
        bytes[..8].copy_from_slice(&offset.to_le_bytes());
        bytes[8..16].copy_from_slice(&id.to_le_bytes());
        let seed = blake3::hash(&bytes[..16]);
        bytes[16..48].copy_from_slice(seed.as_bytes());
        let mut filled = 32;
        while filled < bytes.len() - 16 {
            let n = filled.min(bytes.len() - 16 - filled);
            bytes.copy_within(16..16 + n, 16 + filled);
            filled += n;
        }
        let end = bytes.len() - 4;
        let checksum = crc32fast::hash(&bytes[..end]);
        bytes[end..].copy_from_slice(&checksum.to_le_bytes());
    }
}

pub(super) fn verify(file: &File, range: Range) -> Result<()> {
    let mut actual = Buffer::new(range.size);
    let mut expected = Buffer::new(range.size);
    for id in 0..range.groups {
        let offset = range.offset(id);
        expected.prepare(offset);
        ensure!(
            file.read_at(&mut actual.storage[actual.start..], offset)? == range.size,
            "short read at {offset}"
        );
        ensure!(
            actual.bytes() == expected.bytes(),
            "readback mismatch at {offset}"
        );
    }
    Ok(())
}

pub(super) fn alignment(file: &File, size: usize) -> Result<Value> {
    let fd = file.as_raw_fd();
    // SAFETY: F_GETFL takes a valid fd and no additional arguments.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    ensure!(
        flags >= 0 && flags & libc::O_DIRECT != 0,
        "O_DIRECT unavailable"
    );
    let mut st = std::mem::MaybeUninit::uninit();
    // SAFETY: AT_EMPTY_PATH targets the open fd and statx writes the output.
    let rc = unsafe {
        libc::statx(
            fd,
            c"".as_ptr(),
            libc::AT_EMPTY_PATH,
            libc::STATX_DIOALIGN,
            st.as_mut_ptr(),
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error()).context("statx direct I/O alignment");
    }
    // SAFETY: statx succeeded above.
    let st = unsafe { st.assume_init() };
    ensure!(
        st.stx_mask & libc::STATX_DIOALIGN != 0,
        "unreported direct I/O alignment"
    );
    let mem = st.stx_dio_mem_align as usize;
    let off = st.stx_dio_offset_align as usize;
    ensure!(
        mem > 0 && off > 0 && ALIGN.is_multiple_of(mem) && size.is_multiple_of(off),
        "unsupported alignment mem={mem}, offset={off}"
    );
    Ok(json!({"memory":mem,"offset":off}))
}

// Linux UAPI linux/fiemap.h. The ioctl number encodes only the header size.
#[repr(C)]
#[derive(Default)]
struct Header {
    start: u64,
    length: u64,
    flags: u32,
    mapped: u32,
    count: u32,
    reserved: u32,
}
#[repr(C)]
#[derive(Default)]
struct Map {
    header: Header,
    logical: u64,
    physical: u64,
    length: u64,
    reserved: [u64; 2],
    flags: u32,
    padding: [u32; 3],
}

pub(super) fn check_extents(file: &File, range: Range, unwritten: bool) -> Result<()> {
    let mut pos = range.base;
    let end = range.offset(range.groups);
    while pos < end {
        let mut map = Map {
            header: Header {
                start: pos,
                length: end - pos,
                flags: 1,
                count: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        // SAFETY: Map includes the header and space for the one requested extent.
        if unsafe {
            libc::ioctl(
                file.as_raw_fd(),
                libc::_IOWR::<Header>(b'f' as u32, 11),
                &mut map,
            )
        } != 0
        {
            return Err(io::Error::last_os_error()).context("FIEMAP");
        }
        let next = map
            .logical
            .checked_add(map.length)
            .context("extent overflow")?;
        ensure!(
            map.header.mapped == 1 && map.logical <= pos && next > pos,
            "hole at {pos}"
        );
        // Reject UNKNOWN and DELALLOC. Require the requested UNWRITTEN state.
        ensure!(
            map.flags & 6 == 0 && (map.flags & 0x800 != 0) == unwritten,
            "unexpected extent flags {:#x} at {pos}",
            map.flags
        );
        pos = next;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aligned_payload_and_corruption() {
        for size in [4096, 16384] {
            let mut b = Buffer::new(size);
            assert_eq!(b.bytes().as_ptr().align_offset(ALIGN), 0);
            let f = tempfile::tempfile().unwrap();
            let range = Range {
                size,
                groups: 1,
                base: 4096,
            };
            b.prepare(range.base);
            f.write_all_at(b.bytes(), range.base).unwrap();
            verify(&f, range).unwrap();
            f.write_all_at(&[1], range.base).unwrap();
            assert!(verify(&f, range).is_err());
        }
    }
}
