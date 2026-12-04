/// Pipeline module: transform chain execution and routing.
pub mod binding;
pub mod router;
pub mod transform;

pub use crate::sink::SinkBinding;

#[cfg(test)]
mod fan_out_tests;
