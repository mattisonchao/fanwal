//! fanwal's per-log cache: aligned chunks shared by every cursor, ref
//! counted, and evicted by earliest offset when the cache is full.
//!
//! Internal to fanwal; its API may change in any release.
