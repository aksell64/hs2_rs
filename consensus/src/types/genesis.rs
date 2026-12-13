use crate::types::block::{Block, Command};
use crate::types::certificate::BlockQC;
use crate::types::crypto::{GENESIS_PARENT_TAG, GENESIS_TAG, Notary};
use hotstuff_crypto::sign::Scheme;

pub struct GenesisConfig<S: Scheme, C: Command> {
    pub cmd: C,
    pub qc: BlockQC<S>,
}

pub fn genesis_hash<S: Scheme, C: Command>(notary: &Notary<S>, cmd: &C) -> S::Digest {
    notary.hash_with_tag(GENESIS_TAG, &cmd.encode())
}

pub fn genesis_parent<S: Scheme>(notary: &Notary<S>) -> S::Digest {
    notary.hash_with_tag(GENESIS_PARENT_TAG, &[])
}

pub fn genesis_block<S: Scheme, C: Command>(
    notary: &Notary<S>,
    cfg: GenesisConfig<S, C>,
) -> Option<Block<S, C>> {
    let block = Block {
        parent: genesis_parent(notary),
        hash: genesis_hash(notary, &cfg.cmd),
        cmd: cfg.cmd,
        justify: cfg.qc,
        height: 0,
    };
    is_valid_genesis(notary, &block).then_some(block)
}

pub fn is_valid_genesis<S: Scheme, C: Command>(notary: &Notary<S>, block: &Block<S, C>) -> bool {
    block.height == 0
        && block.parent == genesis_parent(notary)
        && block.hash == genesis_hash(notary, &block.cmd)
        && block.justify.view() == 0
        && block.justify.block() == block.hash
        && notary.verify_qc(&block.justify)
}
