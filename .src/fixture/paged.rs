//! Atomic publication checks shared by every embedded engine.
use crate::{EncryptedStore, Engine, PersistError};

pub(super) fn transaction(store: &EncryptedStore<impl Engine>) {
    let first = ("page", vec![1], Some(vec![5; crate::Sealed::PAGE]));
    let page = store
        .sealed(std::slice::from_ref(&first), &[])
        .expect("first page");
    let result = store.engine().apply_pages(
        2,
        &mut |sink| {
            sink(&page)?;
            Err(PersistError::Failed {
                reason: "last page refused".into(),
            })
        },
        true,
    );
    assert!(
        matches!(result, Err(PersistError::Failed { reason }) if reason == "last page refused")
    );
    assert_eq!(store.get("page", &[1]).expect("rolled back"), None);

    let last = ("page", vec![2], Some(vec![6]));
    store
        .apply_indexed_deferred(&[first, last], &[(vec![99], Some(42))])
        .expect("pages");
    store.sync().expect("durable");
    assert_eq!(
        store.get("page", &[1]).expect("first"),
        Some(vec![5; crate::Sealed::PAGE])
    );
    assert_eq!(store.get("page", &[2]).expect("last"), Some(vec![6]));
    assert_eq!(
        store.scan_index(&[99], &[99], 1, false).expect("index"),
        vec![42]
    );
    store
        .apply_indexed(
            &[("page", vec![1], None), ("page", vec![2], None)],
            &[(vec![99], None)],
        )
        .expect("remove");
}
