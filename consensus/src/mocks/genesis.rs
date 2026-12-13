use crate::mocks::scheme::TestSignature;
use crate::types::block::Command;
use crate::types::certificate::{BlockQC, QuorumCertificate};
use crate::types::crypto::{Hashable, Notary};
use crate::types::genesis::{GenesisConfig, genesis_hash};
use crate::types::vote::Vote;
use hotstuff_crypto::sign::{Certificate, PartialSignature, Scheme};
use hotstuff_types::node::NodeID;
use std::sync::Arc;

pub fn genesis_config<S, C>(scheme: S) -> GenesisConfig<S, C>
where
    S: Scheme<Signature = TestSignature>,
    C: Command + Default,
{
    let scheme = Arc::new(scheme);
    let notary = Notary::new(Arc::clone(&scheme));
    let cmd = C::default();
    let hash = genesis_hash(&notary, &cmd);
    GenesisConfig {
        qc: genesis_qc(scheme.as_ref(), hash),
        cmd,
    }
}

pub fn genesis_qc<S: Scheme<Signature = TestSignature>>(scheme: &S, block: S::Digest) -> BlockQC<S> {
    let subject = Vote { view: 0, block };
    let digest = subject.digest(scheme);
    let partials =
        (0..scheme.committee_size()).map(|i| PartialSignature::new(NodeID::from(i), TestSignature));
    let raw = Certificate::new(digest, scheme.aggregate(digest, partials).unwrap());
    QuorumCertificate { subject, raw }
}