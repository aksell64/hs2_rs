use crate::mocks::scheme::{TestCommand, TestDigest, TestScheme, TestSignature};
use crate::types::certificate::{BlockQC, QuorumCertificate};
use crate::types::crypto::{Notary, Signable};
use crate::types::genesis::{GenesisConfig, genesis_hash};
use crate::types::vote::Vote;
use hotstuff_crypto::sign::{Certificate, PartialSignature, Scheme};
use hotstuff_types::node::NodeID;
use std::sync::Arc;

pub fn genesis_config(n: u32, tag: &str) -> GenesisConfig<TestScheme, TestCommand> {
    let notary = Notary::new(Arc::new(TestScheme { n, id: None }));
    let cmd = TestCommand(0);
    let hash = genesis_hash(&notary, &cmd, tag.as_bytes());
    GenesisConfig {
        qc: genesis_qc(&TestScheme { n, id: None }, hash),
        cmd,
        tag: tag.to_string(),
    }
}

pub fn genesis_qc(scheme: &TestScheme, block: TestDigest) -> BlockQC<TestScheme> {
    let subject = Vote { view: 0, block };
    let digest = subject.digest(scheme);
    let partials =
        (0..scheme.n).map(|i| PartialSignature::new(NodeID::from(i), TestSignature));
    let raw = Certificate::new(digest, scheme.aggregate(digest, partials).unwrap());
    QuorumCertificate { subject, raw }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::genesis::genesis_block;

    #[test]
    fn the_test_genesis_is_valid() {
        let notary = Notary::new(Arc::new(TestScheme { n: 4, id: None }));
        assert!(genesis_block(&notary, genesis_config(4, "test")).is_some());
    }

    #[test]
    fn a_genesis_under_another_tag_is_rejected() {
        let notary = Notary::new(Arc::new(TestScheme { n: 4, id: None }));
        let mut config = genesis_config(4, "test");
        config.tag = "other".to_string();
        assert!(genesis_block(&notary, config).is_none());
    }
}
