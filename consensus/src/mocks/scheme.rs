use crate::types::View;
use crate::types::block::{Block, Command};
use crate::types::certificate::{BlockQC, QuorumCertificate};
use crate::types::crypto::{BLOCK_TAG, GENESIS_PARENT_TAG, GENESIS_TAG, Hashable};
use crate::types::vote::Vote;
use codec::{Decode, DecodeAll, Encode};
use hotstuff_crypto::sign::{
    AggregateSignature, AssemblyError, Certificate, Digest, PartialSignature, Scheme, Signature,
};
use hotstuff_types::node::NodeID;
use hotstuff_types::threshold::{Quorum, Threshold};
use std::collections::{BTreeSet, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Encode, Decode)]
pub struct TestDigest(pub [u8; 4]);

impl AsRef<[u8]> for TestDigest {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Digest for TestDigest {}

#[derive(Clone, Debug, Encode, Decode)]
pub struct TestSignature;

impl Signature for TestSignature {}

#[derive(Clone, Debug, Encode, Decode)]
pub struct TestAggregate {
    subject: TestDigest,
    signers: BTreeSet<NodeID>,
}

impl AggregateSignature for TestAggregate {}

impl TestAggregate {
    pub fn signers(&self) -> &BTreeSet<NodeID> {
        &self.signers
    }
}

pub struct TestScheme {
    pub n: u32,
    pub id: Option<NodeID>,
}

impl Scheme for TestScheme {
    type Signature = TestSignature;
    type Digest = TestDigest;
    type Aggregate = TestAggregate;

    fn hash(&self, bytes: &[u8]) -> TestDigest {
        let mut state = DefaultHasher::new();
        bytes.hash(&mut state);
        TestDigest((state.finish() as u32).to_be_bytes())
    }

    fn committee_size(&self) -> u32 {
        self.n
    }

    fn sign(&self, _: TestDigest) -> Option<PartialSignature<TestSignature>> {
        self.id.map(|id| PartialSignature::new(id, TestSignature))
    }

    fn verify_partial(&self, _: TestDigest, _: &PartialSignature<TestSignature>) -> bool {
        true
    }

    fn aggregate<I>(&self, data_hash: TestDigest, partials: I) -> Result<TestAggregate, AssemblyError>
    where
        I: Iterator<Item = PartialSignature<TestSignature>>,
    {
        Ok(TestAggregate {
            subject: data_hash,
            signers: partials.map(|partial| partial.node_id()).collect(),
        })
    }

    fn verify_aggregate<T: Threshold>(&self, data_hash: TestDigest, aggregate: &TestAggregate) -> bool {
        aggregate.subject == data_hash && aggregate.signers.len() as u32 >= T::required(self.n)
    }
}

#[derive(Clone)]
pub struct IncrementalScheme {
    pub n: u32,
    pub id: Option<NodeID>,
    blocks: Arc<Mutex<BlocksRegistry>>,
}

struct BlocksRegistry {
    next_hash: u64,
    blocks: HashMap<TestDigest, Block<IncrementalScheme, TestCommand>>,
}

impl IncrementalScheme {
    pub fn shared(n: u32) -> Self {
        Self {
            n,
            id: None,
            blocks: Arc::new(Mutex::new(BlocksRegistry {
                next_hash: 1,
                blocks: HashMap::new(),
            })),
        }
    }

    pub fn for_node(&self, id: NodeID) -> Self {
        Self {
            id: Some(id),
            ..self.clone()
        }
    }

    pub fn get_block(&self, hash: TestDigest) -> Option<Block<Self, TestCommand>> {
        self.blocks
            .lock()
            .expect("incremental block registry poisoned")
            .blocks
            .get(&hash)
            .cloned()
    }

    pub fn blocks(&self) -> Vec<Block<Self, TestCommand>> {
        self.blocks
            .lock()
            .expect("incremental block registry poisoned")
            .blocks
            .values()
            .cloned()
            .collect()
    }

    pub fn next_hash(&self) -> u64 {
        self.blocks
            .lock()
            .expect("incremental block registry poisoned")
            .next_hash
    }
}

impl Scheme for IncrementalScheme {
    type Signature = TestSignature;
    type Digest = TestDigest;
    type Aggregate = TestAggregate;

    fn hash(&self, bytes: &[u8]) -> TestDigest {
        TestScheme {
            n: self.n,
            id: self.id,
        }
        .hash(bytes)
    }

    fn hash_with_tag(&self, tag: u8, bytes: &[u8]) -> TestDigest {
        if tag == GENESIS_TAG {
            return digest(0);
        }
        if tag == GENESIS_PARENT_TAG {
            return digest(u32::MAX);
        }
        if tag != BLOCK_TAG {
            return TestScheme {
                n: self.n,
                id: self.id,
            }
            .hash_with_tag(tag, bytes);
        }
        let (parent, cmd, justify, height) =
            <(TestDigest, TestCommand, BlockQC<Self>, u64)>::decode_all(&mut &bytes[..])
                .expect("invalid block hash input");
        let mut registry = self
            .blocks
            .lock()
            .expect("incremental block registry poisoned");
        let encoded_justify = justify.encode();
        if let Some(block) = registry.blocks.values().find(|block| {
            block.parent == parent
                && block.cmd == cmd
                && block.height == height
                && block.justify.encode() == encoded_justify
        }) {
            return block.hash;
        }
        let next_hash = u32::try_from(registry.next_hash).expect("incremental hash space exhausted");
        assert_ne!(next_hash, u32::MAX, "incremental hash space exhausted");
        let hash = digest(next_hash);
        registry.blocks.insert(
            hash,
            Block {
                parent,
                cmd,
                justify,
                height,
                hash,
            },
        );
        registry.next_hash += 1;
        hash
    }

    fn committee_size(&self) -> u32 {
        self.n
    }

    fn sign(&self, _: TestDigest) -> Option<PartialSignature<TestSignature>> {
        self.id.map(|id| PartialSignature::new(id, TestSignature))
    }

    fn verify_partial(&self, _: TestDigest, _: &PartialSignature<TestSignature>) -> bool {
        true
    }

    fn aggregate<I>(
        &self,
        data_hash: TestDigest,
        partials: I,
    ) -> Result<TestAggregate, AssemblyError>
    where
        I: Iterator<Item = PartialSignature<TestSignature>>,
    {
        Ok(TestAggregate {
            subject: data_hash,
            signers: partials.map(|partial| partial.node_id()).collect(),
        })
    }

    fn verify_aggregate<T: Threshold>(
        &self,
        data_hash: TestDigest,
        aggregate: &TestAggregate,
    ) -> bool {
        aggregate.subject == data_hash && aggregate.signers.len() as u32 >= T::required(self.n)
    }
}

#[derive(Clone, Default, PartialEq, Debug, Encode, Decode)]
pub struct TestCommand(pub u64);

impl Command for TestCommand {}

pub fn digest(n: u32) -> TestDigest {
    TestDigest(n.to_be_bytes())
}

pub fn qc(scheme: &TestScheme, view: View, block: TestDigest) -> BlockQC<TestScheme> {
    let subject = Vote { view, block };
    let digest = subject.digest(scheme);
    let partials = (0..Quorum::required(scheme.n))
        .map(|i| PartialSignature::new(NodeID::from(i), TestSignature));
    let raw = Certificate::new(digest, scheme.aggregate(digest, partials).unwrap());
    QuorumCertificate { subject, raw }
}

pub fn block(
    hash: TestDigest,
    parent: TestDigest,
    justify: BlockQC<TestScheme>,
    height: u64,
) -> Block<TestScheme, TestCommand> {
    Block {
        parent,
        cmd: TestCommand(height),
        justify,
        height,
        hash,
    }
}
