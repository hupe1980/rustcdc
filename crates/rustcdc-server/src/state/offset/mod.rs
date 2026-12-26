//! The checkpoint stores. [`super::build`] picks one.

pub(crate) mod kafka;
pub(crate) mod local_fs;
pub(crate) mod remote;
