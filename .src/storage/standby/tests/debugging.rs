//! The debugger among Storage nodes of several: what is set and paused is
//! kept across a succession, and its activation ends with the whole
//! cluster, never with one Storage node.

use debugger::{Change, Read, Standing};

use crate::storage::AdministrationStorage as _;

use super::*;

fn read(client: &StorageClient) -> Standing {
    client.read_debugger(&Read::default()).expect("read")
}

#[test]
fn an_activation_outlasts_its_primary_and_not_the_whole_cluster() {
    let authority = Authority::new();
    let (bound, listed) = listeners(2);
    let owns = [Own::new(), Own::new()];
    let [(one, one_server), (two, two_server)] = settled(
        [&owns[0], &owns[1]],
        (bound, &listed),
        (&authority, peer_timings()),
        1,
    );
    let client = client(&listed, &authority);
    let by = "CN=alice".to_string();
    assert!(
        client
            .change_debugger(&Change::Activate { by: by.clone() })
            .expect("asked")
    );
    let ready = || following(&two);
    assert!(until(Duration::from_secs(5), ready), "{}", two.said());
    one.stop();
    one_server.stop();
    assert!(until(Duration::from_secs(5), || two.is_primary()));
    let kept = read(&client).activation;
    assert!(kept.active && kept.by == by, "{kept:?}");
    two.stop();
    two_server.stop();
    drop((one, two));

    let (bound, listed) = listeners(2);
    let [(one, one_server), (two, two_server)] =
        both_started([&owns[0], &owns[1]], (bound, &listed), &authority);
    let client = super::client(&listed, &authority);
    let ended = read(&client).activation;
    assert!(!ended.active, "{ended:?}");
    for (node, server) in [(one, one_server), (two, two_server)] {
        node.stop();
        server.stop();
    }
}
