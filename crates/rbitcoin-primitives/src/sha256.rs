//! SHA-256 for the paths that hash every transaction byte.
//!
//! `bitcoin_hashes` 0.14 runs on the CPU's SHA instructions on x86 only.
//! A little-endian AArch64 CPU with the SHA2 extension compresses on those
//! instructions here. Every other CPU uses `bitcoin_hashes`.

use bitcoin_hashes::{sha256 as hashes, Hash, HashEngine};

/// Streaming SHA-256. A clone resumes from the same midstate.
#[derive(Clone)]
pub struct Sha256Engine(Backend);

#[derive(Clone)]
enum Backend {
    Hashes(hashes::HashEngine),
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    Arm(arm::Engine),
}

impl Default for Sha256Engine {
    fn default() -> Self {
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        if let Some(engine) = arm::Engine::detect() {
            return Self(Backend::Arm(engine));
        }
        Self(Backend::Hashes(hashes::HashEngine::default()))
    }
}

impl Sha256Engine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn input(&mut self, data: &[u8]) {
        match &mut self.0 {
            Backend::Hashes(engine) => engine.input(data),
            #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
            Backend::Arm(engine) => engine.input(data),
        }
    }

    pub fn finish(self) -> [u8; 32] {
        match self.0 {
            Backend::Hashes(engine) => hashes::Hash::from_engine(engine).to_byte_array(),
            #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
            Backend::Arm(engine) => engine.finish(),
        }
    }

    /// SHA-256 of the SHA-256: a txid or a merkle node.
    pub fn finish_double(self) -> [u8; 32] {
        sha256(&self.finish())
    }
}

impl std::io::Write for Sha256Engine {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.input(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut engine = Sha256Engine::new();
    engine.input(data);
    engine.finish()
}

pub fn sha256d(data: &[u8]) -> [u8; 32] {
    sha256(&sha256(data))
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod arm {
    use core::arch::aarch64::{
        vaddq_u32, vld1q_u32, vld1q_u8, vreinterpretq_u32_u8, vrev32q_u8, vsha256h2q_u32,
        vsha256hq_u32, vsha256su0q_u32, vsha256su1q_u32, vst1q_u32,
    };

    const INITIAL_STATE: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    /// Exists only on a CPU with the SHA2 extension: [`Engine::detect`] is the
    /// one constructor.
    #[derive(Clone)]
    pub struct Engine {
        state: [u32; 8],
        block: [u8; 64],
        len: u64,
    }

    impl Engine {
        pub fn detect() -> Option<Self> {
            std::arch::is_aarch64_feature_detected!("sha2").then_some(Self {
                state: INITIAL_STATE,
                block: [0; 64],
                len: 0,
            })
        }

        pub fn input(&mut self, mut data: &[u8]) {
            let filled = (self.len % 64) as usize;
            self.len += data.len() as u64;
            if filled > 0 {
                let take = data.len().min(64 - filled);
                self.block[filled..filled + take].copy_from_slice(&data[..take]);
                data = &data[take..];
                if filled + take < 64 {
                    return;
                }
                let block = self.block;
                self.compress(&[block]);
            }
            let (blocks, tail) = data.as_chunks::<64>();
            self.compress(blocks);
            self.block[..tail.len()].copy_from_slice(tail);
        }

        /// FIPS 180-4 padding: `0x80`, zeros up to 56 bytes into a block, then
        /// the message length in bits.
        pub fn finish(mut self) -> [u8; 32] {
            let bits = self.len * 8;
            let filled = (self.len % 64) as usize;
            let zeros_end = if filled < 56 {
                56 - filled
            } else {
                120 - filled
            };
            let mut padding = [0u8; 72];
            padding[0] = 0x80;
            padding[zeros_end..zeros_end + 8].copy_from_slice(&bits.to_be_bytes());
            self.input(&padding[..zeros_end + 8]);

            let mut digest = [0u8; 32];
            for (bytes, word) in digest.as_chunks_mut::<4>().0.iter_mut().zip(self.state) {
                *bytes = word.to_be_bytes();
            }
            digest
        }

        fn compress(&mut self, blocks: &[[u8; 64]]) {
            if blocks.is_empty() {
                return;
            }
            // SAFETY: `detect` found the SHA2 extension before this engine existed.
            unsafe { compress_sha2(&mut self.state, blocks) }
        }
    }

    #[target_feature(enable = "sha2")]
    fn compress_sha2(state: &mut [u32; 8], blocks: &[[u8; 64]]) {
        // SAFETY: every load and store is 16 bytes inside `state`, `K`, or one
        // 64-byte block.
        unsafe {
            let mut abcd = vld1q_u32(state.as_ptr());
            let mut efgh = vld1q_u32(state.as_ptr().add(4));
            for block in blocks {
                let (abcd_in, efgh_in) = (abcd, efgh);
                let mut w = [
                    vreinterpretq_u32_u8(vrev32q_u8(vld1q_u8(block.as_ptr()))),
                    vreinterpretq_u32_u8(vrev32q_u8(vld1q_u8(block.as_ptr().add(16)))),
                    vreinterpretq_u32_u8(vrev32q_u8(vld1q_u8(block.as_ptr().add(32)))),
                    vreinterpretq_u32_u8(vrev32q_u8(vld1q_u8(block.as_ptr().add(48)))),
                ];
                for i in 0..16 {
                    if i >= 4 {
                        w[i % 4] = vsha256su1q_u32(
                            vsha256su0q_u32(w[i % 4], w[(i + 1) % 4]),
                            w[(i + 2) % 4],
                            w[(i + 3) % 4],
                        );
                    }
                    let wk = vaddq_u32(w[i % 4], vld1q_u32(K.as_ptr().add(4 * i)));
                    let abcd_before = abcd;
                    abcd = vsha256hq_u32(abcd_before, efgh, wk);
                    efgh = vsha256h2q_u32(efgh, abcd_before, wk);
                }
                abcd = vaddq_u32(abcd, abcd_in);
                efgh = vaddq_u32(efgh, efgh_in);
            }
            vst1q_u32(state.as_mut_ptr(), abcd);
            vst1q_u32(state.as_mut_ptr().add(4), efgh);
        }
    }
}
