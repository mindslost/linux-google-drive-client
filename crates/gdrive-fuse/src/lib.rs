pub mod cache;
pub mod fs;
pub mod mount;

pub use cache::{SparseBlockCache, CHUNK_SIZE_BYTES};
pub use fs::DriveFuseFs;
pub use mount::{mount_stream_fs, recover_stale_mount, unmount_path};

/// Maps a byte range `[offset, offset + size)` to inclusive chunk indices for the default 4 MiB chunk geometry.
pub fn chunk_range(offset: u64, size: u64) -> Option<std::ops::RangeInclusive<u64>> {
    chunk_range_with_size(offset, size, CHUNK_SIZE_BYTES)
}

pub fn chunk_range_with_size(
    offset: u64,
    size: u64,
    chunk_size: u64,
) -> Option<std::ops::RangeInclusive<u64>> {
    if size == 0 || chunk_size == 0 {
        return None;
    }
    let start_chunk = offset / chunk_size;
    let end_byte = offset.saturating_add(size - 1);
    let end_chunk = end_byte / chunk_size;
    Some(start_chunk..=end_chunk)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_byte_ranges_to_4mib_chunks() {
        assert_eq!(chunk_range(0, 0), None);
        assert_eq!(chunk_range(0, 1), Some(0..=0));
        assert_eq!(chunk_range(0, CHUNK_SIZE_BYTES), Some(0..=0));
        assert_eq!(chunk_range(CHUNK_SIZE_BYTES - 1, 2), Some(0..=1));
        assert_eq!(
            chunk_range(CHUNK_SIZE_BYTES * 2 + 128, CHUNK_SIZE_BYTES * 2),
            Some(2..=4)
        );
    }
}
