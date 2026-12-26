//! A write whose rows are produced as it is made, for the timing program to
//! read whose processor time that is (`tests/measured/produced.rs`).

use secret::{Held, KekName};

use super::Memory;
use crate::{EncryptedStore, PersistError, Sealed};

/// How many bytes a page of a large write holds.
pub const PAGE: usize = Sealed::PAGE;

/// Two rows written in one deferred write, the first of `size` bytes, with
/// `work` run as each is produced: before and after a full page, where
/// `size` is a page.
///
/// # Errors
/// Where the store cannot be opened or refuses the write.
pub fn produced(size: usize, mut work: impl FnMut()) -> Result<(), PersistError> {
    let keys = Held::new(secret::fixture::Memory::default());
    let name = KekName::new("runtime").map_err(|why| PersistError::Failed {
        reason: why.to_string(),
    })?;
    let store = EncryptedStore::open(Memory::default(), &keys, &name)?;
    let rows = vec![
        ("message", vec![1], Some(vec![5; size])),
        ("message", vec![2], Some(vec![6])),
    ];
    store.apply_owned_deferred(rows, vec![], |_| work())
}
