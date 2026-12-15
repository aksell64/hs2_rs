module types {
  type NodeID = int

  type Option[a] =
  | Some(a)
  | None

  pure def unwrap(value: Option[a]): a =
    match value {
      | Some(inner) => inner
      | None => [].head()
    }

  type AggregatedSignature =
  | QuorumCert(Set[NodeID])
  | OneHonestCert(Set[NodeID])
  | InvalidCert

  type Certificate = {
    signature: AggregatedSignature,
  }

  type CertifiedBlock = {
    certificate: Certificate,
    block: Hash,
    view: View,
  }

  type CertifiedView = {
    certificate: Certificate,
    view: View,
  }

  type Hash = int

  type Value = Hash

  type Height = int

  type View = int

  type Block = {
    hash: Hash,
    cmd: int,
    parent: Hash,
    height: Height,
    justify: CertifiedBlock
  }

  type BlockGenerator = {
    next_hash: Hash,
    next_cmd: int,
    blocks: Hash -> Block,
  }

  pure def init_block_generator(genesis: Block): BlockGenerator = {
    next_hash: genesis.hash + 1,
    next_cmd: genesis.cmd + 1,
    blocks: Map(genesis.hash -> genesis),
  }

  pure def generate_command(generator: BlockGenerator): { cmd: int, generator: BlockGenerator } =
    { cmd: generator.next_cmd, generator: generator.with("next_cmd", generator.next_cmd + 1) }

  pure def generate_next_block(generator: BlockGenerator, parent: Hash, qc: CertifiedBlock, height: Height): { block: Block, generator: BlockGenerator } =
    val command = generate_command(generator)
    generate_block(command.generator, command.cmd, parent, qc, height)

  pure def generate_block(generator: BlockGenerator, cmd: int, parent: Hash, qc: CertifiedBlock, height: Height): { block: Block, generator: BlockGenerator } =
    val block = {
      hash: generator.next_hash,
      cmd: cmd,
      parent: parent,
      height: height,
      justify: qc,
    }
    {
      block: block,
      generator: {
        next_hash: generator.next_hash + 1,
        next_cmd: generator.next_cmd,
        blocks: generator.blocks.put(block.hash, block),
      },
    }

  pure def create_leaf(hash: Hash, parent: Hash, qc: CertifiedBlock, height: Height): Block = {
    {hash: hash, cmd: hash, parent: parent, justify: qc, height: height}
  }

  type GenericVote = {
    view: View,
    block: Hash,
  }

  const committee_size: int

  pure def f(n: int): int = (n - 1) / 3

  pure def quorum(n: int): int =
    if (n - f(n) > 1) n - f(n) else 1

  pure def timeout_quorum(n: int): int = 2 * f(n) + 1

  pure def is_valid_qc(qc: CertifiedBlock): bool =
    match qc.certificate.signature {
      | QuorumCert(signers) => signers.size() >= quorum(committee_size)
      | _ => false
    }

  pure def is_valid_tc(tc: CertifiedView): bool =
    match tc.certificate.signature {
      | QuorumCert(signers) => signers.size() >= timeout_quorum(committee_size)
      | _ => false
    }

  type Proposal = {
    block: Block,
    view: View,
  }
}

