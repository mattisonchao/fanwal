//! A fan-out append-only log for [compio]: one writer, many cursors, direct I/O.
//!
//! A log lives on one compio thread. The writer appends encoded entries and
//! gets each one's offset back once it is durable; any number of cursors read
//! from one cache shared by the whole log. Nothing is implemented yet.
//!
//! [compio]: https://github.com/compio-rs/compio
