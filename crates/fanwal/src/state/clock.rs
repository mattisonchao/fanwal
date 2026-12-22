use std::time::Instant;

/// The time now, on the runtime's clock: the real one, or under compio-sim
/// (`--cfg compio_sim`) the simulation's virtual one, so that cursor TTLs and
/// cache expiry replay the same for a seed.
#[cfg(not(compio_sim))]
pub(crate) fn now() -> Instant {
    Instant::now()
}

/// The time now, on the runtime's clock: the real one, or under compio-sim
/// (`--cfg compio_sim`) the simulation's virtual one, so that cursor TTLs and
/// cache expiry replay the same for a seed.
#[cfg(compio_sim)]
pub(crate) fn now() -> Instant {
    compio::time::Instant::now().into_std()
}

#[cfg(test)]
#[path = "../tests/state/clock.rs"]
mod tests;
