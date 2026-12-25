//! Conformance checks for the two things an embedder writes: a source and a sink.
//!
//! * [`verify_source`] runs a [`Source`](crate::source::Source) through the runtime and
//!   through the interruptions a pipeline meets.
//! * [`AdapterConformanceSuite`] checks a [`SinkAdapter`].

mod source;

pub use source::{SourceHarness, verify_source};

pub use crate::sink::{
    AdapterConformanceSuite, AdapterGoldenFixture, BasicAdapterConformance, MemorySinkAdapter,
    SinkAdapter, TestResult,
};
