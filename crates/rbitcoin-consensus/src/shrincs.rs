//! SHRINCS signature verification, as specified by the draft BIP in
//! `SHRINCS/shrincs-bip` at `820831a` (`SHRINCS.md`, `impl/shrincs.py`).
//! Later commits up to `5a6878a` change only how signers grind; the
//! vectors of Core's reference branch check the verifier against it. The
//! SHRINCS BIP as submitted (bitcoin/bips#2407, version 0.2.0, commit
//! `7bfbd44`), the pin of the OP_CHECKSHRINCS draft, keeps the same
//! `shrincs_verify` and adds only signer checks.
//!
//! A 48-byte public key `pk_seed ‖ sl_root ‖ sf_root` commits to two signers.
//! `sf_root` is a stateful FXMSS tree of WOTS+C leaves. `sl_root` is a
//! stateless SLH-DSA hypertree with SHRINCS parameters (n = 16, h = 45,
//! d = 5, a = 13, k = 10, lg w = 4). The first signature byte picks the
//! path: 255 is stateless, any other value is the height of the stateful
//! leaf that signed. Each path binds the other path's root into its message
//! digest.
//!
//! Every tweakable hash is SHA-256 truncated to 16 bytes over `pk_seed`
//! zero-padded to one block, then the 22-byte address and the input. A
//! `Keyed` holds that first block's midstate, so `F` and `H` cost one
//! compression each.

use rbitcoin_primitives::sha256::Sha256Engine;

type Node = [u8; 16];

const N: usize = 16;
const PUBKEY_SIZE: usize = 3 * N;
const CHAIN_LAST: u32 = 15;
const CONTEXT_MAX: usize = 255;

/// The indicator byte of a stateless signature; any other is stateful.
pub(crate) const STATELESS_INDICATOR: u8 = 255;
const FXMSS_HEIGHT: usize = 255;
const FXMSS_INDEX_BITS: usize = 64;
const WOTS_C_CHAIN_COUNT: usize = 32;
const WOTS_C_CONSTANT_SUM: u32 = 240;
const WOTS_C_SIGNATURE_SIZE: usize = 2 + WOTS_C_CHAIN_COUNT * N;

const WOTS_TW_CHAIN_COUNT1: usize = 32;
const WOTS_TW_CHAIN_COUNT2: usize = 3;
const WOTS_TW_CHAIN_COUNT: usize = WOTS_TW_CHAIN_COUNT1 + WOTS_TW_CHAIN_COUNT2;
const WOTS_TW_CHECKSUM_MAX: u32 = WOTS_TW_CHAIN_COUNT1 as u32 * CHAIN_LAST;
const SPHX_LAYER_COUNT: usize = 5;
const SPHX_XMSS_HEIGHT: usize = 9;
const SPHX_XMSS_SIGNATURE_SIZE: usize = (WOTS_TW_CHAIN_COUNT + SPHX_XMSS_HEIGHT) * N;
const SPHX_FORS_HEIGHT: usize = 13;
const SPHX_FORS_COUNT: usize = 10;
const FORS_TREE_SIGNATURE_SIZE: usize = (SPHX_FORS_HEIGHT + 1) * N;
const FORS_SIGNATURE_SIZE: usize = SPHX_FORS_COUNT * FORS_TREE_SIGNATURE_SIZE;
const FORS_DIGEST_SIZE: usize = (SPHX_FORS_COUNT * SPHX_FORS_HEIGHT).div_ceil(8);
const SPHX_TREE_INDEX_BITS: usize = SPHX_XMSS_HEIGHT * (SPHX_LAYER_COUNT - 1);
const SPHX_TREE_INDEX_SIZE: usize = SPHX_TREE_INDEX_BITS.div_ceil(8);
const SPHX_LEAF_INDEX_SIZE: usize = SPHX_XMSS_HEIGHT.div_ceil(8);
const SPHX_SIGNATURE_SIZE: usize =
    N + FORS_SIGNATURE_SIZE + SPHX_LAYER_COUNT * SPHX_XMSS_SIGNATURE_SIZE;

const SL_WOTS_TW_HASH: u8 = 0;
const SL_WOTS_TW_PK: u8 = 1;
const SL_XMSS_TREE: u8 = 2;
const SL_FORS_TREE: u8 = 3;
const SL_FORS_ROOTS: u8 = 4;
const SF_WOTS_C_HASH: u8 = 16;
const SF_WOTS_C_PK: u8 = 17;
const SF_FXMSS_TREE: u8 = 18;
const SF_WOTS_C_GRIND: u8 = 22;
/// `H_grind` hashes only the height, index and type of its address.
const GRIND_ADDRESS_SIZE: usize = 10;

/// Why [`verify`] refused a signature.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    /// The public key is not 48 bytes.
    PubkeyLength,
    /// The context is longer than 255 bytes.
    ContextLength,
    /// The signature is not the length its indicator byte implies.
    SignatureLength,
    /// The stateful leaf index does not fit in the leaf's depth.
    LeafIndex,
    /// The WOTS+C counter does not give the constant chain sum.
    Grind,
    /// The recomputed root is not the one in the public key.
    Root,
}

/// The length of a signature whose first byte is `indicator`: 255 is a
/// stateless signature, any other value the height of the stateful leaf
/// that signed. OP_CHECKSHRINCS uses it to tell a hash type byte from the
/// signature.
pub const fn signature_size(indicator: u8) -> usize {
    if indicator == STATELESS_INDICATOR {
        return 1 + SPHX_SIGNATURE_SIZE;
    }
    let depth = FXMSS_HEIGHT - indicator as usize;
    let index_bits = if depth < FXMSS_INDEX_BITS {
        depth
    } else {
        FXMSS_INDEX_BITS
    };
    1 + N + index_bits.div_ceil(8) + WOTS_C_SIGNATURE_SIZE + depth * N
}

/// `shrincs_verify`: `Ok` iff `signature` is a stateful or stateless
/// SHRINCS signature on `message` and `ctx` under `pubkey`.
pub fn verify(pubkey: &[u8], message: &[u8], ctx: &[u8], signature: &[u8]) -> Result<(), Reject> {
    if pubkey.len() != PUBKEY_SIZE {
        return Err(Reject::PubkeyLength);
    }
    if ctx.len() > CONTEXT_MAX {
        return Err(Reject::ContextLength);
    }
    let (pk_seed, roots) = pubkey.split_at(N);
    let (sl_root, sf_root) = roots.split_at(N);
    let key = Keyed::new(pk_seed);
    let bound = BoundMessage { ctx, message };
    match signature.split_first() {
        Some((&indicator, _)) if signature.len() != signature_size(indicator) => {
            Err(Reject::SignatureLength)
        }
        None => Err(Reject::SignatureLength),
        Some((&STATELESS_INDICATOR, rest)) => key.verify_stateless(sl_root, sf_root, bound, rest),
        Some((&leaf_height, rest)) => {
            key.verify_stateful(sl_root, sf_root, bound, leaf_height, rest)
        }
    }
}

/// `0x00 ‖ len(ctx) ‖ ctx ‖ other_root ‖ message`: the message both paths
/// sign, bound to the context and to the root of the path not taken.
#[derive(Clone, Copy)]
struct BoundMessage<'a> {
    ctx: &'a [u8],
    message: &'a [u8],
}

impl BoundMessage<'_> {
    fn feed(self, engine: &mut Sha256Engine, other_root: &[u8]) {
        engine.input(&[0, self.ctx.len() as u8]);
        engine.input(self.ctx);
        engine.input(other_root);
        engine.input(self.message);
    }
}

/// The 22-byte tweakable-hash address: height, index, type, three words.
fn address(height: u8, index: u64, kind: u8, [word1, word2, word3]: [u32; 3]) -> [u8; 22] {
    let mut out = [0u8; 22];
    out[0] = height;
    out[1..9].copy_from_slice(&index.to_be_bytes());
    out[9] = kind;
    out[10..14].copy_from_slice(&word1.to_be_bytes());
    out[14..18].copy_from_slice(&word2.to_be_bytes());
    out[18..22].copy_from_slice(&word3.to_be_bytes());
    out
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut engine = Sha256Engine::new();
    for part in parts {
        engine.input(part);
    }
    engine.finish()
}

fn be_uint(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |acc, &b| acc << 8 | u64::from(b))
}

/// FIPS-205 `base_2b`: `OUT` big-endian groups of `bits` bits from `x`.
fn base_2b<const OUT: usize>(x: &[u8], bits: u32) -> [u32; OUT] {
    let mut bytes = x.iter();
    let mut total = 0u32;
    let mut held = 0u32;
    std::array::from_fn(|_| {
        while held < bits {
            total = total << 8 | u32::from(bytes.next().copied().unwrap_or(0));
            held += 8;
        }
        held -= bits;
        let group = total >> held;
        total &= (1 << held) - 1;
        group
    })
}

/// The tweakable hashes under one `pk_seed`, from its cached first block.
struct Keyed<'a> {
    pk_seed: &'a [u8],
    seeded: Sha256Engine,
}

impl<'a> Keyed<'a> {
    fn new(pk_seed: &'a [u8]) -> Self {
        let mut seeded = Sha256Engine::new();
        seeded.input(pk_seed);
        seeded.input(&[0u8; 64 - N]);
        Self { pk_seed, seeded }
    }

    fn hash(&self, parts: &[&[u8]]) -> Node {
        let mut engine = self.seeded.clone();
        for part in parts {
            engine.input(part);
        }
        let mut out = [0u8; N];
        out.copy_from_slice(&engine.finish()[..N]);
        out
    }

    /// Iterates a Winternitz chain from `start` to its last link.
    fn chain(&self, mut link: Node, start: u32, address_at: impl Fn(u32) -> [u8; 22]) -> Node {
        for step in start..CHAIN_LAST {
            link = self.hash(&[&address_at(step), &link]);
        }
        link
    }

    /// Climbs a Merkle authentication path from the leaf at `index`.
    /// `parent_at(level, index)` addresses the parent `level` steps up.
    fn climb(
        &self,
        mut current: Node,
        index: u64,
        path: &[u8],
        parent_at: impl Fn(usize, u64) -> [u8; 22],
    ) -> Node {
        for (level, sibling) in path.as_chunks::<N>().0.iter().enumerate() {
            let ancestor = index.checked_shr(level as u32).unwrap_or(0);
            let parent = parent_at(level + 1, ancestor >> 1);
            current = if ancestor & 1 == 0 {
                self.hash(&[&parent, &current, sibling])
            } else {
                self.hash(&[&parent, sibling, &current])
            };
        }
        current
    }

    fn verify_stateful(
        &self,
        sl_root: &[u8],
        sf_root: &[u8],
        bound: BoundMessage,
        leaf_height: u8,
        signature: &[u8],
    ) -> Result<(), Reject> {
        let depth = FXMSS_HEIGHT - usize::from(leaf_height);
        let index_size = depth.min(FXMSS_INDEX_BITS).div_ceil(8);
        let (r, rest) = signature.split_at(N);
        let (index_bytes, rest) = rest.split_at(index_size);
        let (wots, path) = rest.split_at(WOTS_C_SIGNATURE_SIZE);
        let leaf_index = be_uint(index_bytes);
        if depth < FXMSS_INDEX_BITS && leaf_index >> depth != 0 {
            return Err(Reject::LeafIndex);
        }
        let leaf = [&[leaf_height][..], &leaf_index.to_be_bytes()].concat();
        let mut inner = Sha256Engine::new();
        for part in [r, self.pk_seed, sf_root, &leaf] {
            inner.input(part);
        }
        bound.feed(&mut inner, sl_root);
        let digest = sha256(&[r, self.pk_seed, &inner.finish(), &leaf]);
        let wots_pk = self.wots_c_pubkey(wots, &digest, leaf_height, leaf_index)?;
        let root = self.climb(wots_pk, leaf_index, path, |level, index| {
            address(leaf_height + level as u8, index, SF_FXMSS_TREE, [0; 3])
        });
        if root[..] != *sf_root {
            return Err(Reject::Root);
        }
        Ok(())
    }

    fn wots_c_pubkey(
        &self,
        signature: &[u8],
        digest: &[u8; 32],
        height: u8,
        index: u64,
    ) -> Result<Node, Reject> {
        let (counter, chains) = signature.split_at(2);
        let grind = address(height, index, SF_WOTS_C_GRIND, [0; 3]);
        let mapped = self.hash(&[&grind[..GRIND_ADDRESS_SIZE], digest, &[0; 8], counter]);
        let indexes = base_2b::<WOTS_C_CHAIN_COUNT>(&mapped, 4);
        if indexes.iter().sum::<u32>() != WOTS_C_CONSTANT_SUM {
            return Err(Reject::Grind);
        }
        let mut tips = [[0u8; N]; WOTS_C_CHAIN_COUNT];
        for (chain, ((tip, link), start)) in tips
            .iter_mut()
            .zip(chains.as_chunks::<N>().0)
            .zip(indexes)
            .enumerate()
        {
            *tip = self.chain(*link, start, |step| {
                address(height, index, SF_WOTS_C_HASH, [0, chain as u32, step])
            });
        }
        let pk_address = address(height, index, SF_WOTS_C_PK, [0; 3]);
        Ok(self.hash(&[&pk_address, tips.as_flattened()]))
    }

    fn verify_stateless(
        &self,
        sl_root: &[u8],
        sf_root: &[u8],
        bound: BoundMessage,
        signature: &[u8],
    ) -> Result<(), Reject> {
        let (r, rest) = signature.split_at(N);
        let (fors, hypertree) = rest.split_at(FORS_SIGNATURE_SIZE);
        let mut inner = Sha256Engine::new();
        for part in [r, self.pk_seed, sl_root] {
            inner.input(part);
        }
        bound.feed(&mut inner, sf_root);
        let digest = sha256(&[r, self.pk_seed, &inner.finish(), &[0; 4]]);
        let (fors_digest, rest) = digest.split_at(FORS_DIGEST_SIZE);
        let (tree_bytes, rest) = rest.split_at(SPHX_TREE_INDEX_SIZE);
        let tree_index = be_uint(tree_bytes) & ((1 << SPHX_TREE_INDEX_BITS) - 1);
        let leaf_index = be_uint(&rest[..SPHX_LEAF_INDEX_SIZE]) & ((1 << SPHX_XMSS_HEIGHT) - 1);
        let fors_pk = self.fors_pubkey(fors, fors_digest, tree_index, leaf_index as u32);
        if self.hypertree_root(fors_pk, hypertree, tree_index, leaf_index)[..] != *sl_root {
            return Err(Reject::Root);
        }
        Ok(())
    }

    fn fors_pubkey(&self, signature: &[u8], digest: &[u8], tree: u64, keypair: u32) -> Node {
        let indexes = base_2b::<SPHX_FORS_COUNT>(digest, SPHX_FORS_HEIGHT as u32);
        let mut roots = [[0u8; N]; SPHX_FORS_COUNT];
        for (i, ((root, tree_sig), leaf)) in roots
            .iter_mut()
            .zip(signature.as_chunks::<FORS_TREE_SIGNATURE_SIZE>().0)
            .zip(indexes)
            .enumerate()
        {
            let leaf_index = ((i as u32) << SPHX_FORS_HEIGHT) + leaf;
            let (secret, path) = tree_sig.split_at(N);
            let leaf_address = address(0, tree, SL_FORS_TREE, [keypair, 0, leaf_index]);
            let hashed = self.hash(&[&leaf_address, secret]);
            *root = self.climb(hashed, u64::from(leaf_index), path, |level, index| {
                address(0, tree, SL_FORS_TREE, [keypair, level as u32, index as u32])
            });
        }
        let roots_address = address(0, tree, SL_FORS_ROOTS, [keypair, 0, 0]);
        self.hash(&[&roots_address, roots.as_flattened()])
    }

    fn hypertree_root(
        &self,
        mut current: Node,
        signature: &[u8],
        mut tree: u64,
        mut leaf: u64,
    ) -> Node {
        for (layer, xmss) in signature
            .as_chunks::<SPHX_XMSS_SIGNATURE_SIZE>()
            .0
            .iter()
            .enumerate()
        {
            let (wots, path) = xmss.split_at(WOTS_TW_CHAIN_COUNT * N);
            let layer = layer as u8;
            let keypair = leaf as u32;
            let wots_pk = self.wots_tw_pubkey(wots, &current, layer, tree, keypair);
            current = self.climb(wots_pk, leaf, path, |level, index| {
                address(layer, tree, SL_XMSS_TREE, [0, level as u32, index as u32])
            });
            leaf = tree & ((1 << SPHX_XMSS_HEIGHT) - 1);
            tree >>= SPHX_XMSS_HEIGHT;
        }
        current
    }

    fn wots_tw_pubkey(
        &self,
        signature: &[u8],
        message: &Node,
        layer: u8,
        tree: u64,
        keypair: u32,
    ) -> Node {
        let digits = base_2b::<WOTS_TW_CHAIN_COUNT1>(message, 4);
        let checksum = WOTS_TW_CHECKSUM_MAX - digits.iter().sum::<u32>();
        let checksum_digits: [u32; WOTS_TW_CHAIN_COUNT2] =
            std::array::from_fn(|i| checksum >> (4 * (WOTS_TW_CHAIN_COUNT2 - 1 - i)) & CHAIN_LAST);
        let mut tips = [[0u8; N]; WOTS_TW_CHAIN_COUNT];
        let starts = digits.into_iter().chain(checksum_digits);
        for (chain, ((tip, link), start)) in tips
            .iter_mut()
            .zip(signature.as_chunks::<N>().0)
            .zip(starts)
            .enumerate()
        {
            *tip = self.chain(*link, start, |step| {
                address(layer, tree, SL_WOTS_TW_HASH, [keypair, chain as u32, step])
            });
        }
        let pk_address = address(layer, tree, SL_WOTS_TW_PK, [keypair, 0, 0]);
        self.hash(&[&pk_address, tips.as_flattened()])
    }
}
