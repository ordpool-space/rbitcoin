//! In-tree Binary Fuse8 (8-bit fingerprints).
//!
//! Algorithm port of FastFilter binary fuse / xorf `BinaryFuse8` (MIT).
//! Field layout matches historical bincode of xorf 0.11; the store refuses
//! those v1 bodies instead of decoding them.
//!
//! References:
//! - <https://arxiv.org/abs/1907.04749>
//! - <https://github.com/ayazhafiz/xorf> (MIT)

use crate::readonly_map::ReadonlyMap;

/// Fingerprint storage: heap while building, mapped after `open_file`.
pub enum Fingerprints {
    Heap(Box<[u8]>),
    Map(ReadonlyMap),
}

impl Fingerprints {
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Heap(b) => b,
            Self::Map(m) => m.fingerprints(),
        }
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Heap(b) => b.len(),
            Self::Map(_) => 0,
        }
    }
}

impl std::ops::Index<usize> for Fingerprints {
    type Output = u8;
    fn index(&self, index: usize) -> &u8 {
        &self.as_slice()[index]
    }
}

impl std::fmt::Debug for Fingerprints {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Heap(b) => f.debug_tuple("Heap").field(&b.len()).finish(),
            Self::Map(m) => f.debug_tuple("Map").field(m).finish(),
        }
    }
}

/// Immutable binary-fuse membership filter over `u64` keys.
#[derive(Debug)]
pub struct BinaryFuse8 {
    pub seed: u64,
    pub segment_length: u32,
    pub segment_length_mask: u32,
    pub segment_count_length: u32,
    pub fingerprints: Fingerprints,
}

#[inline]
#[doc(hidden)]
pub fn mix(key: u64, seed: u64) -> u64 {
    crate::bdz::mix64(key.wrapping_add(seed))
}

#[inline]
#[doc(hidden)]
pub fn fingerprint(hash: u64) -> u64 {
    hash ^ (hash >> 32)
}

#[inline]
#[doc(hidden)]
pub fn segment_length(arity: u32, size: u32) -> u32 {
    if size == 0 {
        return 4;
    }
    match arity {
        3 => 1u32 << ((size as f64).ln() / 3.33_f64.ln() + 2.25).floor() as u32,
        _ => 65536,
    }
}

#[inline]
#[doc(hidden)]
pub fn size_factor(arity: u32, size: u32) -> f64 {
    match arity {
        3 => (1.125_f64).max(0.875 + 0.25 * 1_000_000_f64.ln() / (size as f64).ln()),
        _ => 2.0,
    }
}

#[inline]
#[doc(hidden)]
pub const fn hash_of_hash(
    hash: u64,
    segment_length: u32,
    segment_length_mask: u32,
    segment_count_length: u32,
) -> (u32, u32, u32) {
    let hi = ((hash as u128 * segment_count_length as u128) >> 64) as u64;
    let h0 = hi as u32;
    let mut h1 = h0 + segment_length;
    let mut h2 = h1 + segment_length;
    h1 ^= ((hash >> 18) as u32) & segment_length_mask;
    h2 ^= (hash as u32) & segment_length_mask;
    (h0, h1, h2)
}

#[inline]
#[doc(hidden)]
pub const fn mod3(x: u8) -> u8 {
    if x > 2 {
        x - 3
    } else {
        x
    }
}

#[doc(hidden)]
pub struct Fuse8Geom {
    pub segment_length: u32,
    pub segment_length_mask: u32,
    pub segment_count_length: u32,
    pub fp_array_len: usize,
    pub block_bits: u32,
}

#[doc(hidden)]
pub fn fuse8_geom(size: usize) -> Fuse8Geom {
    const ARITY: u32 = 3;
    let segment_length: u32 = segment_length(ARITY, size as u32).min(262_144);
    let segment_length_mask: u32 = segment_length - 1;
    let factor = size_factor(ARITY, size as u32);
    let capacity: u32 = if size > 1 {
        (size as f64 * factor).round() as u32
    } else {
        0
    };
    let init_segment_count = capacity.saturating_add(segment_length - 1) / segment_length;
    let array_len = init_segment_count * segment_length;
    let proposed = array_len.saturating_add(segment_length - 1) / segment_length;
    let segment_count = if proposed < ARITY {
        1
    } else {
        proposed - (ARITY - 1)
    };
    let fp_array_len = ((segment_count + ARITY - 1) * segment_length) as usize;
    let segment_count_length = segment_count * segment_length;
    let mut block_bits = 1u32;
    while (1u32 << block_bits) < segment_count {
        block_bits += 1;
    }
    Fuse8Geom {
        segment_length,
        segment_length_mask,
        segment_count_length,
        fp_array_len,
        block_bits,
    }
}

#[doc(hidden)]
pub struct Fuse8Peel<'a> {
    pub alone: &'a mut [u32],
    pub t2count: &'a mut [u8],
    pub t2hash: &'a mut [u64],
    pub reverse_h: &'a mut [u8],
    pub reverse_order: &'a mut [u64],
    pub h012: &'a mut [u32; 6],
    pub capacity: usize,
    pub geom: &'a Fuse8Geom,
}

#[doc(hidden)]
pub fn fuse8_peel_stack(p: &mut Fuse8Peel<'_>) -> usize {
    let mut qsize = 0usize;
    for i in 0..p.capacity {
        p.alone[qsize] = i as u32;
        if (p.t2count[i] >> 2) == 1 {
            qsize += 1;
        }
    }
    let mut stack_size = 0usize;
    while qsize > 0 {
        qsize -= 1;
        let index = p.alone[qsize] as usize;
        if (p.t2count[index] >> 2) != 1 {
            continue;
        }
        let hash = p.t2hash[index];
        let found: u8 = p.t2count[index] & 3;
        p.reverse_h[stack_size] = found;
        p.reverse_order[stack_size] = hash;
        stack_size += 1;

        let (index1, index2, index3) = hash_of_hash(
            hash,
            p.geom.segment_length,
            p.geom.segment_length_mask,
            p.geom.segment_count_length,
        );
        p.h012[1] = index2;
        p.h012[2] = index3;
        p.h012[3] = index1;
        p.h012[4] = p.h012[1];

        let other_index1 = p.h012[(found + 1) as usize] as usize;
        p.alone[qsize] = other_index1 as u32;
        if (p.t2count[other_index1] >> 2) == 2 {
            qsize += 1;
        }
        p.t2count[other_index1] = p.t2count[other_index1].wrapping_sub(4);
        p.t2count[other_index1] ^= mod3(found + 1);
        p.t2hash[other_index1] ^= hash;

        let other_index2 = p.h012[(found + 2) as usize] as usize;
        p.alone[qsize] = other_index2 as u32;
        if (p.t2count[other_index2] >> 2) == 2 {
            qsize += 1;
        }
        p.t2count[other_index2] = p.t2count[other_index2].wrapping_sub(4);
        p.t2count[other_index2] ^= mod3(found + 2);
        p.t2hash[other_index2] ^= hash;
    }
    stack_size
}

impl BinaryFuse8 {
    /// Build from distinct keys. Fails on construction timeout (usually dups).
    pub fn try_from_keys(keys: &[u64]) -> Result<Self, &'static str> {
        let size = keys.len();
        let geom = fuse8_geom(size);
        let segment_length = geom.segment_length;
        let segment_length_mask = geom.segment_length_mask;
        let segment_count_length = geom.segment_count_length;
        let fp_array_len = geom.fp_array_len;
        let block_bits = geom.block_bits;

        let mut rng = 1u64;
        let mut seed = crate::bdz::splitmix64(&mut rng);
        let capacity = fp_array_len;
        let mut alone = vec![0u32; capacity];
        let mut t2count = vec![0u8; capacity];
        let mut t2hash = vec![0u64; capacity];
        let mut reverse_h = vec![0u8; size];
        let mut reverse_order = vec![0u64; size + 1];
        reverse_order[size] = 1;

        let start_pos_len: usize = 1 << block_bits;
        let mut start_pos = vec![0usize; start_pos_len];
        let mut h012 = [0u32; 6];
        let mut done = false;
        let mut ultimate_size = 0usize;
        const MAX_ITER: usize = 1_000;

        for _ in 0..MAX_ITER {
            // `i` is the segment index in the start-pos formula, not a slice walk.
            #[allow(clippy::needless_range_loop)]
            for i in 0..start_pos_len {
                start_pos[i] = ((i as u64).wrapping_mul(size as u64) >> block_bits) as usize;
            }
            for &key in keys {
                let hash = mix(key, seed);
                let mut segment_index = hash >> (64 - block_bits);
                while reverse_order[start_pos[segment_index as usize]] != 0 {
                    segment_index += 1;
                    segment_index &= (1 << block_bits) - 1;
                }
                reverse_order[start_pos[segment_index as usize]] = hash;
                start_pos[segment_index as usize] += 1;
            }

            let mut error = false;
            let mut duplicates = 0usize;
            for &hash in reverse_order.iter().take(size) {
                let (index1, index2, index3) = hash_of_hash(
                    hash,
                    segment_length,
                    segment_length_mask,
                    segment_count_length,
                );
                let (index1, index2, index3) = (index1 as usize, index2 as usize, index3 as usize);
                t2count[index1] = t2count[index1].wrapping_add(4);
                t2hash[index1] ^= hash;
                t2count[index2] = t2count[index2].wrapping_add(4);
                t2count[index2] ^= 1;
                t2hash[index2] ^= hash;
                t2count[index3] = t2count[index3].wrapping_add(4);
                t2count[index3] ^= 2;
                t2hash[index3] ^= hash;

                if ((t2hash[index1] == 0) && (t2count[index1] == 8))
                    || ((t2hash[index2] == 0) && (t2count[index2] == 8))
                    || ((t2hash[index3] == 0) && (t2count[index3] == 8))
                {
                    duplicates += 1;
                    t2count[index1] = t2count[index1].wrapping_sub(4);
                    t2hash[index1] ^= hash;
                    t2count[index2] = t2count[index2].wrapping_sub(4);
                    t2count[index2] ^= 1;
                    t2hash[index2] ^= hash;
                    t2count[index3] = t2count[index3].wrapping_sub(4);
                    t2count[index3] ^= 2;
                    t2hash[index3] ^= hash;
                }
                error = t2count[index1] < 4 || t2count[index2] < 4 || t2count[index3] < 4;
            }
            if error {
                reverse_order[..size].fill(0);
                for i in 0..capacity {
                    t2count[i] = 0;
                    t2hash[i] = 0;
                }
                seed = crate::bdz::splitmix64(&mut rng);
                continue;
            }

            let stack_size = fuse8_peel_stack(&mut Fuse8Peel {
                alone: &mut alone,
                t2count: &mut t2count,
                t2hash: &mut t2hash,
                reverse_h: &mut reverse_h,
                reverse_order: &mut reverse_order,
                h012: &mut h012,
                capacity,
                geom: &geom,
            });

            if stack_size + duplicates == size {
                ultimate_size = stack_size;
                done = true;
                break;
            }

            reverse_order[..size].fill(0);
            for i in 0..capacity {
                t2count[i] = 0;
                t2hash[i] = 0;
            }
            seed = crate::bdz::splitmix64(&mut rng);
        }
        if !done {
            return Err("Failed to construct binary fuse filter.");
        }

        drop(alone);
        drop(t2count);
        drop(t2hash);
        drop(start_pos);
        let mut fingerprints = vec![0u8; fp_array_len].into_boxed_slice();

        let size = ultimate_size;
        for i in (0..size).rev() {
            let hash = reverse_order[i];
            let xor2 = fingerprint(hash) as u8;
            let (index1, index2, index3) = hash_of_hash(
                hash,
                segment_length,
                segment_length_mask,
                segment_count_length,
            );
            let found = reverse_h[i] as usize;
            h012[0] = index1;
            h012[1] = index2;
            h012[2] = index3;
            h012[3] = h012[0];
            h012[4] = h012[1];
            fingerprints[h012[found] as usize] = xor2
                ^ fingerprints[h012[found + 1] as usize]
                ^ fingerprints[h012[found + 2] as usize];
        }

        Ok(Self {
            seed,
            segment_length,
            segment_length_mask,
            segment_count_length,
            fingerprints: Fingerprints::Heap(fingerprints),
        })
    }

    #[inline]
    pub fn contains(&self, key: u64) -> bool {
        let hash = mix(key, self.seed);
        let mut f = fingerprint(hash) as u8;
        let (h0, h1, h2) = hash_of_hash(
            hash,
            self.segment_length,
            self.segment_length_mask,
            self.segment_count_length,
        );
        f ^= self.fingerprints[h0 as usize]
            ^ self.fingerprints[h1 as usize]
            ^ self.fingerprints[h2 as usize];
        f == 0
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.fingerprints.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn fingerprint_heap_bytes(&self) -> usize {
        self.fingerprints.heap_bytes()
    }
}
