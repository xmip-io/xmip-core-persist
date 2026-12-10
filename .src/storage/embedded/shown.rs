//! How an embedded Storage node shows itself in a diagnostic: the schema
//! version each database holds, its epoch, what its writer keeps and how
//! many follow it — never its stores or its clock, whose keys and state are
//! not a diagnostic's to show.

use std::fmt;

use super::Embedded;
use crate::Engine;

impl<R: Engine + 'static, A: Engine> fmt::Debug for Embedded<R, A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Embedded")
            .field("versions", &self.versions)
            .field("epoch", &self.epoch)
            .field("kept", &self.kept)
            .field("standbys", &self.standbys)
            .finish_non_exhaustive()
    }
}
