use std::str::FromStr;

use bitcoin::blockdata::constants;
use bitcoin::consensus::Params as BtcParams;
use bitcoin::hashes::Hash;
use bitcoin::script::ScriptBuf;
use bitcoin::{BlockHash, CompactTarget, Network, Target};

use crate::versionbits::{Deployment, DeploymentStart, Deployments, VersionBitsParams, NO_TIMEOUT};

/// Height from which BIP34's ancestry no longer turns BIP30 off (Core).
pub const BIP34_IMPLIES_BIP30_LIMIT: u32 = 1_983_702;

#[doc(hidden)]
pub fn bip34_block_hash(display_hex: &str) -> BlockHash {
    BlockHash::from_str(display_hex).expect("BIP34 block hash")
}

/// Mainnet-style retargeting on regtest at a chosen block time and period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct RegtestRetarget {
    /// Bits for heights 1 through the first retarget height, whose period
    /// timespan would otherwise start at the 2011 genesis timestamp.
    pub start_bits: CompactTarget,
    /// Easiest target a retarget may reach. A retarget multiplies the target
    /// by up to four period timespans; this keeps that product in 256 bits.
    pub ceiling: Target,
    /// Hardest target a retarget may reach: the smallest whose hardest step,
    /// `timespan / 4` over `timespan` in integers, is above zero. Below it a
    /// retarget can reach the zero target, which no hash meets.
    pub floor: Target,
}

/// Static chain parameters for validation.
#[derive(Debug, Clone)]
pub struct ChainParams {
    pub network: Network,
    pub genesis_hash: BlockHash,
    /// Core's `ConnectBlock` returns before adding the genesis block's
    /// coinbase to the coin view, so its outputs are never spendable.
    pub genesis_coinbase_txid: [u8; 32],
    pub pow_limit: Target,
    /// rust-bitcoin consensus params (retarget spacing, no_pow_retargeting, …).
    pub btc: BtcParams,
    /// BIP325 signet challenge script (`None` = not a signet).
    pub signet_challenge: Option<ScriptBuf>,
    /// `-testactivationheight=csv@H` overlay (`None` = network default).
    pub csv_height_overlay: Option<u32>,
    /// `-testactivationheight=segwit@H` overlay (`None` = network default).
    pub segwit_height_overlay: Option<u32>,
    /// `-testactivationheight=p2mr@H` overlay (`None` = network default).
    pub p2mr_height_overlay: Option<u32>,
    /// Subsidy halving interval overlay (`None` = network default).
    pub subsidy_halving_overlay: Option<u32>,
    /// Regtest fixed difficulty for every block at height >= 1 (`None` = the
    /// network `pow_limit` bits). `header::apply_regtest_pow_overlay` applies
    /// it on regtest only, from `next_work_bits` and the off-tip header check.
    /// With `regtest_retarget` set it is the start bits of the first period.
    pub regtest_pow_bits_overlay: Option<CompactTarget>,
    /// Regtest retargeting (`None` = Core regtest, which never retargets). Set
    /// by [`ChainParams::apply_regtest_retarget`].
    #[doc(hidden)]
    pub regtest_retarget: Option<RegtestRetarget>,
    /// Header hash at BIP34 height that turns BIP30 off. `None` on signet and
    /// regtest (Core's null hash), so BIP30 stays on at every height.
    pub bip34_hash: Option<BlockHash>,
    /// Core `Consensus::Params::vDeployments`.
    pub deployments: Deployments,
    /// Core `enforce_BIP94`: a retarget multiplies the period's first `nBits`,
    /// and a period's first header is at most 600 seconds before its parent.
    pub enforce_bip94: bool,
    /// BIP 54 consensus cleanup from block 1 (Core
    /// `DEPLOYMENT_CONSENSUSCLEANUP` at `ALWAYS_ACTIVE`).
    pub enforce_bip54: bool,
    /// BIP 95 Testnet 5. rust-bitcoin 0.32 has no such network, so `network`
    /// is `Testnet4`, which has the same address encodings and buried
    /// heights. This selects the genesis block and the message start.
    pub testnet5: bool,
}

impl ChainParams {
    pub fn for_network(network: rbitcoin_primitives::Network) -> Self {
        match network {
            rbitcoin_primitives::Network::Mainnet => Self::mainnet(),
            rbitcoin_primitives::Network::Testnet => Self::testnet(),
            rbitcoin_primitives::Network::Signet => Self::signet(),
            rbitcoin_primitives::Network::Testnet4 => Self::testnet4(),
            rbitcoin_primitives::Network::Testnet5 => Self::testnet5(),
            rbitcoin_primitives::Network::Regtest => Self::regtest(),
        }
    }

    pub fn regtest() -> Self {
        let genesis = constants::genesis_block(Network::Regtest);
        let mut btc = BtcParams::new(Network::Regtest);
        // rust-bitcoin still carries Core's historical regtest heights
        // (BIP34=100_000_000, BIP65=1351, BIP66=1251). Core `CRegTestParams`
        // sets all three to 1.
        btc.bip34_height = 1;
        btc.bip65_height = 1;
        btc.bip66_height = 1;
        // rust-bitcoin gives regtest the mainnet two weeks. Core's one day
        // makes the period 144 blocks, where the min-difficulty walk stops
        // and the period-edge time floors apply.
        btc.pow_target_timespan = 24 * 60 * 60;
        Self {
            network: Network::Regtest,
            genesis_hash: genesis.block_hash(),
            genesis_coinbase_txid: genesis.txdata[0].compute_txid().to_byte_array(),
            pow_limit: Target::MAX_ATTAINABLE_REGTEST,
            btc,
            signet_challenge: None,
            csv_height_overlay: None,
            segwit_height_overlay: None,
            p2mr_height_overlay: None,
            subsidy_halving_overlay: None,
            regtest_pow_bits_overlay: None,
            regtest_retarget: None,
            bip34_hash: None,
            deployments: Deployments::new(Deployment {
                bit: 28,
                start: DeploymentStart::Time(0),
                timeout: NO_TIMEOUT,
                min_activation_height: 0,
                period: 144,
                threshold: 108,
            }),
            enforce_bip94: false,
            enforce_bip54: false,
            testnet5: false,
        }
    }

    pub fn mainnet() -> Self {
        let genesis = constants::genesis_block(Network::Bitcoin);
        Self {
            network: Network::Bitcoin,
            genesis_hash: genesis.block_hash(),
            genesis_coinbase_txid: genesis.txdata[0].compute_txid().to_byte_array(),
            pow_limit: Target::MAX_ATTAINABLE_MAINNET,
            btc: BtcParams::new(Network::Bitcoin),
            signet_challenge: None,
            csv_height_overlay: None,
            segwit_height_overlay: None,
            p2mr_height_overlay: None,
            subsidy_halving_overlay: None,
            regtest_pow_bits_overlay: None,
            regtest_retarget: None,
            bip34_hash: Some(bip34_block_hash(
                // Core `consensus.BIP34Hash`: mainnet block 227931.
                "000000000000024b89b42a942fe0d9fea3bb44ab7bd1b19115dd6a759c0808b8",
            )),
            deployments: Deployments::new(Deployment::never_active_testdummy(1815)),
            enforce_bip94: false,
            enforce_bip54: false,
            testnet5: false,
        }
    }

    pub fn testnet() -> Self {
        let genesis = constants::genesis_block(Network::Testnet);
        Self {
            network: Network::Testnet,
            genesis_hash: genesis.block_hash(),
            genesis_coinbase_txid: genesis.txdata[0].compute_txid().to_byte_array(),
            pow_limit: Target::MAX_ATTAINABLE_TESTNET,
            btc: BtcParams::new(Network::Testnet),
            signet_challenge: None,
            csv_height_overlay: None,
            segwit_height_overlay: None,
            p2mr_height_overlay: None,
            subsidy_halving_overlay: None,
            regtest_pow_bits_overlay: None,
            regtest_retarget: None,
            bip34_hash: Some(bip34_block_hash(
                "0000000023b3a96d3484e5abb3755c413e7d41500f8e2a5c3f0dd01299cd8ef8",
            )),
            deployments: Deployments::new(Deployment::never_active_testdummy(1512)),
            enforce_bip94: false,
            enforce_bip54: false,
            testnet5: false,
        }
    }

    /// Core `CTestNet4Params`. BIP34's hash is null there, so BIP30 stays on
    /// at every height, as on signet.
    pub fn testnet4() -> Self {
        let genesis = constants::genesis_block(Network::Testnet4);
        Self {
            network: Network::Testnet4,
            genesis_hash: genesis.block_hash(),
            genesis_coinbase_txid: genesis.txdata[0].compute_txid().to_byte_array(),
            pow_limit: Target::MAX_ATTAINABLE_TESTNET,
            btc: BtcParams::new(Network::Testnet4),
            signet_challenge: None,
            csv_height_overlay: None,
            segwit_height_overlay: None,
            p2mr_height_overlay: None,
            subsidy_halving_overlay: None,
            regtest_pow_bits_overlay: None,
            regtest_retarget: None,
            bip34_hash: None,
            deployments: Deployments::new(Deployment::never_active_testdummy(1512)),
            enforce_bip94: true,
            enforce_bip54: false,
            testnet5: false,
        }
    }

    /// BIP 95 and Core `CTestNet5Params`. The pow limit is the genesis
    /// block's `nBits`, and no block may fall back to it after a slow parent.
    pub fn testnet5() -> Self {
        let genesis = testnet5_genesis_block();
        let pow_limit = Target::from_compact(genesis.header.bits);
        let mut btc = BtcParams::new(Network::Testnet4);
        btc.allow_min_difficulty_blocks = false;
        btc.max_attainable_target = pow_limit;
        Self {
            genesis_hash: genesis.block_hash(),
            genesis_coinbase_txid: genesis.txdata[0].compute_txid().to_byte_array(),
            pow_limit,
            btc,
            enforce_bip94: false,
            enforce_bip54: true,
            testnet5: true,
            ..Self::testnet4()
        }
    }

    pub fn signet() -> Self {
        Self::custom_signet(crate::signet::default_signet_challenge(), 10 * 60)
            .expect("default signet block time is nonzero")
    }

    /// Build custom BIP325 signet parameters.
    ///
    /// `block_time` changes PoW target spacing while retaining Signet's two-week
    /// target timespan, matching Bitcoin Core's `signetblocktime` behavior.
    pub fn custom_signet(challenge: ScriptBuf, block_time: u64) -> Result<Self, &'static str> {
        if block_time == 0 {
            return Err("signet block time must be greater than zero");
        }
        let genesis = constants::genesis_block(Network::Signet);
        let mut btc = BtcParams::new(Network::Signet);
        btc.pow_target_spacing = block_time;
        Ok(Self {
            network: Network::Signet,
            genesis_hash: genesis.block_hash(),
            genesis_coinbase_txid: genesis.txdata[0].compute_txid().to_byte_array(),
            pow_limit: Target::MAX_ATTAINABLE_SIGNET,
            btc,
            signet_challenge: Some(challenge),
            csv_height_overlay: None,
            segwit_height_overlay: None,
            p2mr_height_overlay: None,
            subsidy_halving_overlay: None,
            regtest_pow_bits_overlay: None,
            regtest_retarget: None,
            bip34_hash: None,
            deployments: Deployments::new(Deployment::never_active_testdummy(1815)),
            enforce_bip94: false,
            enforce_bip54: false,
            testnet5: false,
        })
    }

    /// True for the genesis coinbase txid, which is never a coin.
    #[inline]
    pub fn is_genesis_coinbase(&self, txid: &[u8; 32]) -> bool {
        *txid == self.genesis_coinbase_txid
    }

    pub fn difficulty_adjustment_interval(&self) -> u32 {
        self.btc.difficulty_adjustment_interval() as u32
    }

    pub fn no_pow_retargeting(&self) -> bool {
        self.btc.no_pow_retargeting
    }

    /// How far before its parent a difficulty period's first header may be:
    /// Core `MAX_TIMEWARP_TESTNET4` with BIP94, `MAX_TIMEWARP_BIP54` with
    /// BIP 54. `None` is no rule.
    pub fn max_timewarp(&self) -> Option<u32> {
        if self.enforce_bip94 {
            Some(crate::header::MAX_TIMEWARP_BIP94)
        } else if self.enforce_bip54 {
            Some(crate::header::MAX_TIMEWARP_BIP54)
        } else {
            None
        }
    }

    /// BIP 54: `height` is the last block of a difficulty period, whose
    /// timestamp is not before the period's first block.
    pub fn bip54_period_last(&self, height: u32) -> bool {
        let interval = self.difficulty_adjustment_interval();
        self.enforce_bip54 && interval > 1 && height % interval == interval - 1
    }

    /// Height of the difficulty period's first header that the header at
    /// `height` is checked against: the period that just ended at a retarget
    /// height, and with BIP 54 the current period at its last height. `None`
    /// is a height that reads no such header.
    pub fn period_first_height(&self, height: u32) -> Option<u32> {
        let interval = self.difficulty_adjustment_interval();
        if self.bip54_period_last(height) {
            return Some(height + 1 - interval);
        }
        if interval == 0 || !height.is_multiple_of(interval) || self.no_pow_retargeting() {
            return None;
        }
        height.checked_sub(interval)
    }

    pub fn allow_min_difficulty_blocks(&self) -> bool {
        self.btc.allow_min_difficulty_blocks
    }

    pub fn subsidy_halving_interval(&self) -> u32 {
        if let Some(n) = self.subsidy_halving_overlay {
            return n.max(1);
        }
        if self.network == Network::Regtest {
            150
        } else {
            210_000
        }
    }

    /// Override the network subsidy halving interval.
    pub fn overlay_subsidy_halving_interval(&mut self, interval: u32) {
        self.subsidy_halving_overlay = Some(interval.max(1));
    }

    /// Coinbase maturity in blocks (Core default).
    pub fn coinbase_maturity(&self) -> u32 {
        100
    }

    /// BIP34 coinbase-height push required at this height?
    #[inline]
    pub fn bip34_active_at(&self, height: u32) -> bool {
        height >= self.btc.bip34_height
    }

    /// Core skips BIP30 only when this block is above BIP34 height, below
    /// [`BIP34_IMPLIES_BIP30_LIMIT`], and the header at BIP34 height is
    /// [`Self::bip34_hash`].
    #[inline]
    pub fn bip30_skipped_for_bip34_ancestry(
        &self,
        height: u32,
        ancestor_at_bip34: Option<BlockHash>,
    ) -> bool {
        if height >= BIP34_IMPLIES_BIP30_LIMIT {
            return false;
        }
        let Some(expect) = self.bip34_hash else {
            return false;
        };
        if height <= self.btc.bip34_height {
            return false;
        }
        ancestor_at_bip34 == Some(expect)
    }

    /// Mainnet heights whose BIP30 exception depends on the block hash.
    /// Every other height can skip hashing the header.
    #[inline]
    pub fn bip30_exception_height(&self, height: u32) -> bool {
        self.network == Network::Bitcoin && matches!(height, 91_842 | 91_880)
    }

    /// Core `IsBIP30Repeat`: the two mainnet blocks that overwrite an earlier
    /// **unspent** coinbase (not the spent-duplicate rule).
    ///
    /// `d5d27987…` at 91812 is overwritten by 91842 (30 blocks later — still
    /// immature). `e3bf3d07…` at 91722 is overwritten by 91880. Core skips
    /// BIP30 for those two **hashes** so IBD can pass. Every other pre-BIP34
    /// overwrite of an unspent sibling is still `bad-txns-BIP30`.
    #[inline]
    pub fn is_bip30_repeat(&self, height: u32, block_hash: BlockHash) -> bool {
        if !self.bip30_exception_height(height) {
            return false;
        }
        match height {
            91842 => {
                block_hash
                    == block_hash_from_display_hex(
                        "00000000000a4d0a398161ffc163c503763b1f4360639393e0e4c8e300e0caec",
                    )
            }
            91880 => {
                block_hash
                    == block_hash_from_display_hex(
                        "00000000000743f190a18c5577a3c2d2a1f610ae9601ac046a38084ccb7cd721",
                    )
            }
            _ => false,
        }
    }

    #[inline]
    pub fn bip65_active_at(&self, height: u32) -> bool {
        height >= self.btc.bip65_height
    }

    /// BIP66 strict DER encoding required?
    #[inline]
    pub fn bip66_active_at(&self, height: u32) -> bool {
        height >= self.btc.bip66_height
    }

    /// BIP112 CHECKSEQUENCEVERIFY active?
    ///
    /// Buried heights match Bitcoin Core `CMainParams` / `SigNetParams` and
    /// Bitcoin Inquisition (same buried CSV on mainnet/signet):
    /// mainnet 419328, testnet3 770112, signet/testnet4 1, regtest 1.
    #[inline]
    pub fn csv_active_at(&self, height: u32) -> bool {
        height >= self.csv_height()
    }

    /// Buried height for BIP68/112/113 (CSV package).
    pub fn csv_height(&self) -> u32 {
        if let Some(h) = self.csv_height_overlay {
            return h;
        }
        match self.network {
            Network::Bitcoin => 419_328,
            Network::Testnet => 770_112,
            Network::Signet | Network::Testnet4 => 1,
            // Core regtest historically 432; we use 1 (always-on for local mining).
            Network::Regtest => 1,
        }
    }

    /// BIP141/143/147 segwit consensus active?
    ///
    /// Core + Inquisition: mainnet 481824, testnet3 834624, signet 1, regtest 0
    /// (always). Signet BIP325 blocks carry witness from height 1 — archive prep
    /// must not apply this gate with a fake height 0 (see `ValidationContext`).
    #[inline]
    pub fn segwit_active_at(&self, height: u32) -> bool {
        height >= self.segwit_height()
    }

    pub fn segwit_height(&self) -> u32 {
        if let Some(h) = self.segwit_height_overlay {
            return h;
        }
        match self.network {
            Network::Bitcoin => 481_824,
            Network::Testnet => 834_624,
            Network::Signet | Network::Testnet4 => 1,
            Network::Regtest => 0,
        }
    }

    /// Core `-testactivationheight=name@height`, on every network but mainnet.
    /// A custom signet uses it to set its own heights (SHRINCSnet: `p2mr@1850`).
    ///
    /// Names match Core v31.1 `GetBuriedDeployment`: `segwit`, `bip34`,
    /// `dersig`, `cltv`, `csv`, plus `p2mr` of the BIP 360 draft. Confirm /
    /// script jobs read these getters.
    pub fn apply_test_activation_height(
        &mut self,
        name: &str,
        height: u32,
    ) -> Result<(), &'static str> {
        if self.network == Network::Bitcoin {
            return Err("testactivationheight may not be used on mainnet");
        }
        match name {
            "bip34" => self.btc.bip34_height = height,
            "dersig" => self.btc.bip66_height = height,
            "cltv" => self.btc.bip65_height = height,
            "csv" => self.csv_height_overlay = Some(height),
            "segwit" => self.segwit_height_overlay = Some(height),
            "p2mr" => self.p2mr_height_overlay = Some(height),
            _ => return Err("invalid testactivationheight name"),
        }
        Ok(())
    }

    /// Core `-vbparams`: a deployment's start, timeout and minimum
    /// activation height. Core refuses it on mainnet only.
    pub fn apply_version_bits_params(
        &mut self,
        vb: &VersionBitsParams,
    ) -> Result<(), &'static str> {
        if self.network == Network::Bitcoin {
            return Err("--version-bits-params may not be used on mainnet");
        }
        let dep = self.deployments.get_mut(vb.id);
        dep.start = vb.start;
        dep.timeout = vb.timeout;
        dep.min_activation_height = vb.min_activation_height;
        Ok(())
    }

    /// Core `-test=bip94`: enforce BIP94 on regtest. Core refuses `-test` on
    /// any other network.
    pub fn apply_test_bip94(&mut self) -> Result<(), &'static str> {
        if self.network != Network::Regtest {
            return Err("test=bip94 is regtest only");
        }
        self.enforce_bip94 = true;
        Ok(())
    }

    /// Fix regtest difficulty at `bits` for every block at height >= 1.
    ///
    /// Refuses other networks, a zero, negative or overflowing target, and a
    /// target not harder than `pow_limit` (a no-op). Not a Bitcoin Core option.
    pub fn apply_regtest_pow_bits(&mut self, bits: u32) -> Result<(), &'static str> {
        if self.network != Network::Regtest {
            return Err("regtest_pow_bits is regtest only");
        }
        let bits = CompactTarget::from_consensus(bits);
        let raw = bits.to_consensus();
        // Core `SetCompact`: 8-bit exponent, then a sign bit and a 23-bit mantissa.
        let exp = raw >> 24;
        let sign = 1u32 << 23;
        let mantissa = raw & (sign - 1);
        let negative = mantissa != 0 && (raw & sign) != 0;
        let overflows = mantissa != 0
            && (exp > 34
                || (mantissa > u32::from(u8::MAX) && exp > 33)
                || (mantissa > u32::from(u16::MAX) && exp > 32));
        if negative || overflows {
            return Err("regtest_pow_bits is negative or overflows");
        }
        let target = Target::from_compact(bits);
        if target == Target::ZERO {
            return Err("regtest_pow_bits target is zero");
        }
        if target >= self.pow_limit {
            return Err("regtest_pow_bits is not harder than the regtest pow limit");
        }
        self.regtest_pow_bits_overlay = Some(bits);
        Ok(())
    }

    /// Retarget regtest difficulty as mainnet does, toward one block per
    /// `block_time` seconds, every `interval` blocks.
    ///
    /// Clears Core regtest's no-retarget and min-difficulty rules. Heights 1
    /// through `interval` carry the [`ChainParams::apply_regtest_pow_bits`]
    /// overlay, or the ceiling bits when it is unset, so apply that first.
    /// Refuses other networks, a zero block time, an interval below 2, a
    /// timespan under 4 seconds or past `u32::MAX`, and an overlay easier
    /// than the ceiling or harder than the floor. Not a Bitcoin Core option.
    pub fn apply_regtest_retarget(
        &mut self,
        block_time: u64,
        interval: u32,
    ) -> Result<(), &'static str> {
        if self.network != Network::Regtest {
            return Err("regtest retargeting is regtest only");
        }
        if block_time == 0 {
            return Err("regtest block time must be greater than zero");
        }
        if interval < 2 {
            return Err("regtest retarget interval must be at least 2");
        }
        let timespan = block_time
            .checked_mul(u64::from(interval))
            .filter(|t| *t <= u64::from(u32::MAX))
            .ok_or("regtest block time times retarget interval is too long")?;
        // Core floors the lower clamp at timespan / 4. At zero, a period with
        // no elapsed time retargets to a zero target that no hash meets.
        if timespan < 4 {
            return Err("regtest block time times retarget interval must be at least 4 seconds");
        }
        let ceiling = retarget_ceiling(timespan);
        let floor = retarget_floor(timespan);
        let start_bits = match self.regtest_pow_bits_overlay {
            Some(bits) if Target::from_compact(bits) >= ceiling => {
                return Err("regtest_pow_bits is easier than the regtest retarget ceiling");
            }
            Some(bits) if Target::from_compact(bits) < floor => {
                return Err("regtest_pow_bits is harder than the regtest retarget floor");
            }
            Some(bits) => bits,
            None => ceiling.to_compact_lossy(),
        };
        self.btc.pow_target_spacing = block_time;
        self.btc.pow_target_timespan = timespan;
        self.btc.no_pow_retargeting = false;
        self.btc.allow_min_difficulty_blocks = false;
        self.btc.max_attainable_target = ceiling;
        self.regtest_retarget = Some(RegtestRetarget {
            start_bits,
            ceiling,
            floor,
        });
        Ok(())
    }

    /// Parse compact bits as hex, `0x` optional (`0x1e0fffff`).
    pub fn parse_regtest_pow_bits(spec: &str) -> Result<u32, &'static str> {
        let hex = spec
            .strip_prefix("0x")
            .or_else(|| spec.strip_prefix("0X"))
            .unwrap_or(spec);
        u32::from_str_radix(hex, 16).map_err(|_| "invalid compact bits (hex, up to 8 digits)")
    }

    /// Parse one Core `name@height` token.
    pub fn parse_test_activation_height(spec: &str) -> Result<(&str, u32), &'static str> {
        let (name, rest) = spec.split_once('@').ok_or("invalid format (name@height)")?;
        if name.is_empty() {
            return Err("invalid format (name@height)");
        }
        let height: u32 = rest.parse().map_err(|_| "invalid height")?;
        Ok((name, height))
    }

    /// BIP341/342 taproot active?
    ///
    /// Core mainnet buried 709632 (Inquisition same). Signet/testnet4: 1.
    /// Testnet3: ~2011968 (Inquisition `TaprootHeight`; Core may still use
    /// versionbits — we pin buried for script flags).
    #[inline]
    pub fn taproot_active_at(&self, height: u32) -> bool {
        height >= self.taproot_height()
    }

    pub fn taproot_height(&self) -> u32 {
        match self.network {
            Network::Bitcoin => 709_632,
            Network::Testnet => 2_011_968,
            Network::Signet | Network::Testnet4 => 1,
            Network::Regtest => 0,
        }
    }

    /// BIP 360 P2MR (draft) active? bip-checkshrincs activates with it: one
    /// deployment, `p2mr`, in the reference branch of Core.
    #[inline]
    pub fn p2mr_active_at(&self, height: u32) -> bool {
        height >= self.p2mr_height()
    }

    /// The draft is deployed on regtest, from height 1 as in the reference
    /// branch of Core. Elsewhere it activates only at a
    /// `-testactivationheight=p2mr@H` overlay.
    pub fn p2mr_height(&self) -> u32 {
        if let Some(h) = self.p2mr_height_overlay {
            return h;
        }
        match self.network {
            Network::Regtest => 1,
            Network::Bitcoin | Network::Testnet | Network::Signet | Network::Testnet4 => u32::MAX,
        }
    }
}

#[doc(hidden)]
pub fn block_hash_from_display_hex(hex: &str) -> BlockHash {
    hex.parse().expect("block hash hex")
}

/// Mainnet block at height 966_143 (Core v32.1 `defaultAssumeValid`,
/// display order). The default milestone hash. The skip is still the two
/// height lookups, not Core's assumevalid predicate.
pub const MAINNET_MILESTONE_HASH: &str =
    "00000000000000000000748969ec33043c0e52a763c6dd5193861f559f2c72e3";

/// Core v32.1 mainnet `nMinimumChainWork` (display hex, big-endian).
pub const MAINNET_MIN_CHAIN_WORK: &str =
    "000000000000000000000000000000000000000145ec036acc5ba740052af1a0";

/// Testnet3 block at height 5_128_859 (Core v32.1 `defaultAssumeValid`,
/// display order). Same role as [`MAINNET_MILESTONE_HASH`].
pub const TESTNET_MILESTONE_HASH: &str =
    "00000000b318a3703d14a844c55ef507f4c2fc8f8766e24271fd43c180c51637";

/// Core v32.1 testnet3 `nMinimumChainWork` (display hex, big-endian).
pub const TESTNET_MIN_CHAIN_WORK: &str =
    "0000000000000000000000000000000000000000000017f49f702147f10c0eb6";

/// Core v32.1 testnet4 `nMinimumChainWork` (display hex, big-endian), from the
/// same `chainparams.cpp` as the mainnet and testnet3 floors.
pub const TESTNET4_MIN_CHAIN_WORK: &str =
    "000000000000000000000000000000000000000000000e346a558455ade8eca9";

/// Default IBD milestone height. `0` means full script validation.
///
/// Signet and testnet4 are 0 on purpose: their IBD runs every script (slower than a
/// height skip; that is the dress rehearsal). Mainnet (966_143) and testnet3
/// (5_128_859) defaults are paired with [`default_milestone_anchor`].
/// Operators still override with `--milestone HEIGHT` (height-only) or
/// `--milestone 0`.
pub fn default_milestone_height(network: rbitcoin_primitives::Network) -> u32 {
    match network {
        rbitcoin_primitives::Network::Mainnet => 966_143,
        rbitcoin_primitives::Network::Testnet => 5_128_859,
        rbitcoin_primitives::Network::Signet
        | rbitcoin_primitives::Network::Testnet4
        | rbitcoin_primitives::Network::Testnet5
        | rbitcoin_primitives::Network::Regtest => 0,
    }
}

/// Anchor for the default milestone (block hash at the default height plus
/// Core `nMinimumChainWork`). `None` where the default is 0.
pub fn default_milestone_anchor(
    network: rbitcoin_primitives::Network,
) -> Option<crate::milestone::MilestoneAnchor> {
    let hash = match network {
        rbitcoin_primitives::Network::Mainnet => MAINNET_MILESTONE_HASH,
        rbitcoin_primitives::Network::Testnet => TESTNET_MILESTONE_HASH,
        rbitcoin_primitives::Network::Signet
        | rbitcoin_primitives::Network::Testnet4
        | rbitcoin_primitives::Network::Testnet5
        | rbitcoin_primitives::Network::Regtest => return None,
    };
    Some(crate::milestone::MilestoneAnchor {
        hash: block_hash_from_display_hex(hash),
        min_work_be: default_min_chain_work_be(network)?,
    })
}

/// Core `nMinimumChainWork` as 32 big-endian bytes, where we ship one.
pub fn default_min_chain_work_be(network: rbitcoin_primitives::Network) -> Option<[u8; 32]> {
    match network {
        rbitcoin_primitives::Network::Mainnet => {
            Some(min_work_from_display_hex(MAINNET_MIN_CHAIN_WORK))
        }
        rbitcoin_primitives::Network::Testnet => {
            Some(min_work_from_display_hex(TESTNET_MIN_CHAIN_WORK))
        }
        rbitcoin_primitives::Network::Testnet4 => {
            Some(min_work_from_display_hex(TESTNET4_MIN_CHAIN_WORK))
        }
        rbitcoin_primitives::Network::Signet
        | rbitcoin_primitives::Network::Testnet5
        | rbitcoin_primitives::Network::Regtest => None,
    }
}

#[doc(hidden)]
pub fn min_work_from_display_hex(hex: &str) -> [u8; 32] {
    rbitcoin_primitives::hex_decode(hex)
        .expect("min chain work hex")
        .try_into()
        .expect("min chain work hex")
}

/// Verify height-0 block hash matches params genesis.
pub fn check_genesis_hash(params: &ChainParams, hash: BlockHash) -> bool {
    hash == params.genesis_hash
}

pub fn genesis_block(params: &ChainParams) -> bitcoin::block::Block {
    if params.testnet5 {
        return testnet5_genesis_block();
    }
    constants::genesis_block(params.network)
}

/// BIP 95 genesis block, mined at mainnet height 975,744.
const TESTNET5_GENESIS_HEX: &str = "\
    00c0302200000000000000000000000000000000000000000000000000000000000000008de2a6b556ecb5\
    6779c34481ede767f09b2ae214f37ab1ad34085b5cb699588c91ebf76affff0f1a31913d65010100000001\
    0000000000000000000000000000000000000000000000000000000000000000ffffffff5b04ffff001d01\
    044c52323032362d31312d313420393735373434203030303030303030303030303030303030303031323365\
    3236383165326638326163646362393433306131356565633234636338356234303036393164343739ffff\
    ffff0100f2052a010000000a6a0895ebf76a0200000000000000";

fn testnet5_genesis_block() -> bitcoin::block::Block {
    bitcoin::consensus::encode::deserialize_hex(TESTNET5_GENESIS_HEX)
        .expect("testnet5 genesis block hex")
}

/// Largest target `t` with `t * 4 * timespan` at most `2^256 - 1`: that
/// all-ones value divided by `4 * timespan`, one byte of long division at a time.
fn retarget_ceiling(timespan: u64) -> Target {
    let divisor = u128::from(timespan.saturating_mul(4).max(1));
    let mut bytes = [0u8; 32];
    let mut rem = 0u128;
    for byte in &mut bytes {
        rem = (rem << 8) + u128::from(u8::MAX);
        // rem < divisor * 256 here, so the quotient fits a byte.
        *byte = u8::try_from(rem / divisor).unwrap_or(u8::MAX);
        rem %= divisor;
    }
    Target::from_be_bytes(bytes)
}

/// Smallest target whose hardest retarget step, `timespan / 4` over
/// `timespan` in Core's integer arithmetic, is still above zero.
fn retarget_floor(timespan: u64) -> Target {
    let floor = timespan.div_ceil(timespan >> 2);
    let mut bytes = [0u8; 32];
    bytes[24..].copy_from_slice(&floor.to_be_bytes());
    Target::from_be_bytes(bytes)
}
