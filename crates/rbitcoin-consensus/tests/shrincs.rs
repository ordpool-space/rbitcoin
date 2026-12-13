use bitcoin::hex::FromHex;
use rbitcoin_consensus::shrincs::{signature_size, verify, Reject};

struct Vector {
    pubkey: Vec<u8>,
    message: Vec<u8>,
    ctx: Vec<u8>,
    signature: Vec<u8>,
}

impl Vector {
    fn verify(&self) -> Result<(), Reject> {
        verify(&self.pubkey, &self.message, &self.ctx, &self.signature)
    }

    fn with_signature(&self, edit: impl FnOnce(&mut Vec<u8>)) -> Result<(), Reject> {
        let mut signature = self.signature.clone();
        edit(&mut signature);
        verify(&self.pubkey, &self.message, &self.ctx, &signature)
    }
}

fn hex(field: &str) -> Vec<u8> {
    Vec::<u8>::from_hex(field.trim()).expect("fixture hex")
}

fn csv_vectors(text: &str, columns: [&str; 4]) -> Vec<Vector> {
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().expect("header").trim().split(',').collect();
    let at = |name: &str| header.iter().position(|h| *h == name).expect("column");
    let [pubkey, message, ctx, signature] = columns.map(at);
    lines
        .map(|line| {
            let row: Vec<&str> = line.trim().split(',').collect();
            Vector {
                pubkey: hex(row[pubkey]),
                message: hex(row[message]),
                ctx: hex(row[ctx]),
                signature: hex(row[signature]),
            }
        })
        .collect()
}

const COLUMNS: [&str; 4] = ["pubkey", "message", "ctx", "signature"];

fn upstream() -> Vec<Vector> {
    csv_vectors(
        include_str!("fixtures/shrincs/signatures_valid.csv"),
        COLUMNS,
    )
}

fn interop() -> Vec<Vector> {
    csv_vectors(include_str!("fixtures/shrincs/interop.csv"), COLUMNS)
}

/// Row 1 of `signatures_valid.csv`: the first leaf of a depth-6 UXMSS key,
/// at leaf depth 1 (height 254, index 1).
fn stateful_shallow() -> Vector {
    upstream().swap_remove(0)
}

/// Row 4 of `signatures_valid.csv`: the stateless (SLH-DSA) path.
fn stateless() -> Vector {
    upstream().swap_remove(3)
}

#[test]
fn shrincs_accepts_every_reference_signature() {
    let vectors: Vec<Vector> = upstream().into_iter().chain(interop()).collect();
    let indicators: Vec<u8> = vectors.iter().map(|v| v.signature[0]).collect();
    assert_eq!(indicators, [254, 252, 250, 255, 190, 0, 246, 252, 255]);
    for (row, vector) in vectors.iter().enumerate() {
        assert_eq!(vector.verify(), Ok(()), "row {row}");
    }
}

#[test]
fn shrincs_rejects_a_valid_signature_under_other_inputs() {
    let other_key = &upstream()[2].pubkey;
    for (v, reject) in [
        (stateful_shallow(), Reject::Grind),
        (stateless(), Reject::Root),
    ] {
        let rejects = [
            verify(&v.pubkey, b"hellp", &v.ctx, &v.signature),
            verify(&v.pubkey, &v.message, b"x", &v.signature),
            verify(other_key, &v.message, &v.ctx, &v.signature),
        ];
        assert_eq!(rejects, [Err(reject); 3]);
    }
}

#[test]
fn shrincs_rejects_bad_lengths_before_hashing() {
    let sf = stateful_shallow();
    let sl = stateless();
    assert_eq!(
        verify(&sf.pubkey[..47], &sf.message, &sf.ctx, &sf.signature),
        Err(Reject::PubkeyLength)
    );
    assert_eq!(
        verify(&sf.pubkey, &sf.message, &[0; 256], &sf.signature),
        Err(Reject::ContextLength)
    );
    assert_eq!(
        verify(&sf.pubkey, &sf.message, &sf.ctx, &[]),
        Err(Reject::SignatureLength)
    );
    assert_eq!(
        sf.with_signature(|s| s.push(0)),
        Err(Reject::SignatureLength)
    );
    assert_eq!(
        sf.with_signature(|s| {
            s.pop();
        }),
        Err(Reject::SignatureLength)
    );
    assert_eq!(
        sl.with_signature(|s| s.push(0)),
        Err(Reject::SignatureLength)
    );
    assert_eq!(
        sl.with_signature(|s| {
            s.pop();
        }),
        Err(Reject::SignatureLength)
    );
    assert_eq!(
        sf.with_signature(|s| s[0] = 255),
        Err(Reject::SignatureLength)
    );
    assert_eq!(
        sf.with_signature(|s| s[0] = 253),
        Err(Reject::SignatureLength)
    );
}

#[test]
fn shrincs_rejects_a_leaf_index_outside_its_depth() {
    let sf = stateful_shallow();
    assert_eq!(sf.signature[17], 1);
    assert_eq!(sf.with_signature(|s| s[17] = 2), Err(Reject::LeafIndex));
}

#[test]
fn shrincs_rejects_a_tampered_stateful_signature() {
    let sf = stateful_shallow();
    let r = 1;
    let counter = 18;
    let chain = 20;
    let auth = sf.signature.len() - 1;
    assert_eq!(
        sf.with_signature(|s| s[counter + 1] ^= 1),
        Err(Reject::Grind)
    );
    assert_eq!(sf.with_signature(|s| s[r] ^= 1), Err(Reject::Grind));
    assert_eq!(sf.with_signature(|s| s[17] = 0), Err(Reject::Grind));
    assert_eq!(sf.with_signature(|s| s[chain] ^= 1), Err(Reject::Root));
    assert_eq!(sf.with_signature(|s| s[auth] ^= 1), Err(Reject::Root));
}

#[test]
fn shrincs_rejects_a_tampered_stateless_signature() {
    let sl = stateless();
    let r = 1;
    let fors = 17;
    let hypertree = sl.signature.len() - 1;
    for at in [r, fors, hypertree] {
        assert_eq!(
            sl.with_signature(|s| s[at] ^= 1),
            Err(Reject::Root),
            "byte {at}"
        );
    }
}

#[test]
fn shrincs_binds_each_path_to_the_other_root() {
    const SL_ROOT: usize = 16;
    const SF_ROOT: usize = 32;
    let flip = |v: &Vector, at: usize| {
        let mut pubkey = v.pubkey.clone();
        pubkey[at] ^= 1;
        verify(&pubkey, &v.message, &v.ctx, &v.signature)
    };
    assert_eq!(flip(&stateful_shallow(), SL_ROOT), Err(Reject::Grind));
    assert_eq!(flip(&stateless(), SF_ROOT), Err(Reject::Root));
}

/// Lengths from the reference (shrincs-bip `5a6878a`), on both sides of each
/// change in the width of the leaf index: 255 is stateless, and any other
/// indicator is the height of the stateful leaf.
#[test]
fn shrincs_signature_size_follows_the_indicator() {
    let table = [
        (255, 5777),
        (254, 548),
        (247, 660),
        (246, 677),
        (239, 789),
        (238, 806),
        (191, 1563),
        (190, 1579),
        (1, 4603),
        (0, 4619),
    ];
    for (indicator, size) in table {
        assert_eq!(signature_size(indicator), size, "indicator {indicator}");
    }
    for v in upstream().into_iter().chain(interop()) {
        assert_eq!(signature_size(v.signature[0]), v.signature.len());
    }
}

/// The vectors that Bitcoin Core's reference branch checks its verifier
/// with (`src/test/data/shrincs_vectors.json`): valid and invalid
/// signatures at the pin the draft BIPs name.
#[test]
fn shrincs_matches_the_core_reference_vectors() {
    let vectors: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("fixtures/shrincs/core_vectors.json")).expect("json");
    assert_eq!(vectors.len(), 41);
    for v in &vectors {
        let field = |name: &str| hex(v[name].as_str().expect("hex field"));
        let got = verify(
            &field("pubkey"),
            &field("msg"),
            &field("ctx"),
            &field("sig"),
        );
        let comment = v["comment"].as_str().expect("comment");
        assert_eq!(
            got.is_ok(),
            v["valid"].as_bool().expect("valid"),
            "{comment}: {got:?}"
        );
    }
}
