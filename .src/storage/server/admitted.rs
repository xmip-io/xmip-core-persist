//! Who the Storage plane admits, and to what (`identity::authorize::plane`): a
//! node's certificate to every operation but following the primary, which
//! only a Storage node listed asks, any other to none.
//!
//! A node's is a certificate that authenticates servers too and whose
//! subject's common name is one of the cluster's nodes, as the slice the
//! Storage node runs lists them (ADR-0034, amendment 2026-12-06). Until
//! 2026-12-06 any certificate of the cluster's authority that
//! authenticates servers was a node's, and the authority issued one to any
//! client on the premises that proved a name (the code review of
//! 2026-12-06).

use identity::authorize::plane::Rule;

use super::super::standby::StorageNode;

/// A caller that is none of the cluster's nodes: its certificate
/// authenticates a client alone, a person's, or its subject names no node
/// of the cluster.
pub(super) const OTHER: u8 = 0;
/// A caller whose certificate authenticates a server too and names a node
/// of the cluster: a node's.
pub(super) const NODE: u8 = 1;
/// A node whose certificate is one a Storage node listed presents: that
/// Storage node, which alone may follow the primary, be handed its writes,
/// whole copies and data keys, and be named its successor (open problem
/// 135; ADR-0056, amendment 2026-11-24).
pub(super) const STORAGE: u8 = 2;

/// Who may ask the Storage plane what: following the primary a Storage
/// node's, every other read and every write a node's, the secrets'
/// operations named so none of them falls to a broader rule later.
pub(crate) const RULES: &[Rule] = &[
    Rule::new("read", "follow", STORAGE),
    Rule::new("read", "read_secret", NODE),
    Rule::new("read", "list_secrets", NODE),
    Rule::new("write", "write_secret", NODE),
    Rule::new("read", "*", NODE),
    Rule::new("write", "*", NODE),
];

/// The standing of a caller of `standing` that proved, on `guarded`, the
/// certificate a Storage node `node` lists presents: a Storage node's, and
/// its place among those listed, worked out by `node` and never said by the
/// caller (`standby::proven`); as it is otherwise. Whether it is a node is
/// asked first: its handshake refused a certificate of another authority,
/// and one of no node's standing — a person's — is never looked for among
/// those listed, so it never has `node` ask them again (open problem 160).
pub(super) fn storage_node(
    guarded: &tls::GuardedServer,
    node: &StorageNode,
    standing: u8,
) -> (u8, Option<usize>) {
    if standing != NODE {
        return (standing, None);
    }
    let leaf = guarded.conn.peer_certificates().and_then(<[_]>::first);
    match leaf.and_then(|leaf| node.listed_as(leaf.as_ref())) {
        Some(place) => (STORAGE, Some(place)),
        None => (standing, None),
    }
}

/// Why a caller of `standing` may not follow, `refused` by the plane: a
/// node none of the Storage nodes listed is, by the certificate it proved,
/// or a caller that is no node at all.
pub(super) fn refused_to_follow(refused: &str, standing: u8) -> String {
    if standing == NODE {
        format!("{refused}: it is none of the Storage nodes listed, by the certificate it proved")
    } else {
        format!("{refused}: it is no node, by the certificate it proved")
    }
}

/// The node a caller of `standing` whose certificate's subject is `who`
/// is: its common name (`tls::Name`). None for any caller that is no node.
/// What it wrote and took is counted against it (`counted`), and a
/// standby it is, following, is known by it (`standby::followers`).
pub(super) fn node(who: Option<&str>, standing: u8) -> Option<String> {
    let who = tls::Name::parse(who.filter(|_| standing == NODE)?);
    who.common_name().map(str::to_string)
}

/// Who the connection proved, and its standing: a node of the cluster's
/// `nodes`, or other, by what its certificate authenticates and the node
/// its subject names ([`standing`]).
pub(super) fn caller(guarded: &tls::GuardedServer, nodes: &[String]) -> (Option<String>, u8) {
    let Some(leaf) = guarded.conn.peer_certificates().and_then(<[_]>::first) else {
        return (None, OTHER);
    };
    let who = tls::peer::Peer::of(&guarded.conn)
        .ok()
        .flatten()
        .map(|peer| peer.subject);
    let standing = standing(
        who.as_deref(),
        tls::peer::authenticates_servers(leaf),
        nodes,
    );
    (who, standing)
}

/// The standing of a caller whose certificate's subject is `who`: a
/// node's where the certificate `serves`, authenticating servers too, and
/// its common name is one of the cluster's `nodes` (`tls::Name::one_of`);
/// other where either is not so.
fn standing(who: Option<&str>, serves: bool, nodes: &[String]) -> u8 {
    let named = who.map(tls::Name::parse).is_some_and(|who| {
        who.common_name()
            .is_some_and(|name| tls::Name::one_of(name, nodes))
    });
    if serves && named { NODE } else { OTHER }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Until 2026-12-06 a certificate that authenticates servers was a
    /// node's whatever its subject named.
    #[test]
    fn a_node_is_a_certificate_that_serves_and_names_a_node_of_the_cluster() {
        let nodes = ["Store-02".to_string(), "edge-01".to_string()];
        assert_eq!(standing(Some("CN=Store-02"), true, &nodes), NODE);
        assert_eq!(
            standing(Some("O=Xmip,CN=store-02"), true, &nodes),
            NODE,
            "case aside"
        );
        assert_eq!(
            standing(Some("CN=edge-01"), false, &nodes),
            OTHER,
            "a person's"
        );
        assert_eq!(standing(Some("CN=thief.example"), true, &nodes), OTHER);
        assert_eq!(
            standing(Some("O=Xmip"), true, &nodes),
            OTHER,
            "no node named"
        );
        assert_eq!(standing(None, true, &nodes), OTHER);
        assert_eq!(standing(Some("CN=Store-02"), true, &[]), OTHER);
    }
}
