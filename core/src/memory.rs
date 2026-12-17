//! Giving freed memory back to the system.

/// Hands the C allocator's free pages back to the system. glibc keeps memory freed in the middle
/// of its heap: after a snapshot replaced the books (old and new held at once for a moment), or
/// after the maps shrank at a canonical block, the process would stay at its peak size. Other
/// allocators give such memory back by themselves.
pub(crate) fn release() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        extern "C" {
            fn malloc_trim(pad: usize) -> std::ffi::c_int;
        }
        // SAFETY: malloc_trim only returns unused pages; it touches no memory in use.
        unsafe {
            malloc_trim(0);
        }
    }
}
