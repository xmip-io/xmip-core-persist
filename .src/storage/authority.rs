//! A cluster's certificate authority for the tests of a node and its
//! Storage nodes over mutual TLS, and the identities it issues. Test-only.

/// The node every identity [`Authority::issue`] issues is for: the
/// cluster's one node where a test names no other.
pub(crate) const NODE: &str = "node";

/// The cluster's nodes where every node's identity is
/// [`Authority::issue`]'s: [`NODE`] alone, what a Storage node under test
/// admits as a node (`server::admitted`; ADR-0034, amendment 2026-12-06).
pub(crate) fn nodes() -> Vec<String> {
    vec![NODE.to_string()]
}

/// A cluster's certificate authority.
pub(crate) struct Authority(rcgen::CertifiedIssuer<'static, rcgen::KeyPair>);

impl Authority {
    pub(crate) fn new() -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("params");
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate().expect("a key");
        Self(rcgen::CertifiedIssuer::self_signed(params, key).expect("signed"))
    }

    /// An identity for the node [`NODE`] at 127.0.0.1, trusting `anchors`:
    /// server and client authentication, as a node's certificate is
    /// (ADR-0034).
    pub(crate) fn issue(&self, anchors: &Self) -> tls::Identity {
        self.issue_node(anchors, NODE)
    }

    /// An identity for the node `node` at 127.0.0.1, trusting `anchors`:
    /// server and client authentication, its subject's common name the
    /// node's.
    pub(crate) fn issue_node(&self, anchors: &Self, node: &str) -> tls::Identity {
        let uses = [
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        self.named(anchors, &uses, Some(node))
    }

    /// An identity for a person, trusting `anchors`: client authentication
    /// alone, as an operator's certificate is.
    pub(crate) fn issue_person(&self, anchors: &Self) -> tls::Identity {
        self.issued(anchors, &[rcgen::ExtendedKeyUsagePurpose::ClientAuth])
    }

    fn issued(&self, anchors: &Self, uses: &[rcgen::ExtendedKeyUsagePurpose]) -> tls::Identity {
        self.named(anchors, uses, None)
    }

    fn named(
        &self,
        anchors: &Self,
        uses: &[rcgen::ExtendedKeyUsagePurpose],
        node: Option<&str>,
    ) -> tls::Identity {
        let key = rcgen::KeyPair::generate().expect("a key");
        let mut params =
            rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()]).expect("params");
        params.extended_key_usages = uses.to_vec();
        if let Some(node) = node {
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, node);
        }
        let leaf = params.signed_by(&key, &self.0).expect("issued");
        tls::Identity::from_pem(
            leaf.pem().as_bytes(),
            key.serialize_pem().as_bytes(),
            anchors.0.pem().as_bytes(),
        )
        .expect("identity")
    }
}
