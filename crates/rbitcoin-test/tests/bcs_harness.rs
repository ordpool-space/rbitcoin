//! `bcs-harness` takes the draft deployments' flag names (P2MR,
//! CHECKSHRINCS) and gives Core's verdict on every shared vector of the
//! reference branch of Core (`rbitcoin-consensus` fixture
//! `pq_script_assets.json`), so a differential run can cover the drafts.

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

use bitcoin::consensus::{deserialize, serialize};
use bitcoin::hex::{DisplayHex, FromHex};
use bitcoin::{ScriptBuf, Transaction, TxOut, Witness};
use serde_json::{json, Value};

fn hex(s: &Value) -> Vec<u8> {
    Vec::<u8>::from_hex(s.as_str().expect("hex string")).expect("fixture hex")
}

#[test]
fn bcs_harness_verifies_the_draft_vectors_under_their_flag_names() {
    let text = include_str!(
        "../../rbitcoin-consensus/tests/fixtures/pq_script_assets/pq_script_assets.json"
    );
    let entries: Vec<Value> = serde_json::from_str(text).expect("fixture json");
    let mut requests = Vec::new();
    let mut want = Vec::new();
    for entry in &entries {
        let flags: Vec<&str> = entry["flags"].as_str().expect("flags").split(',').collect();
        let base: Transaction = deserialize(&hex(&entry["tx"])).expect("fixture tx");
        let spent: Vec<Value> = entry["prevouts"]
            .as_array()
            .expect("prevouts")
            .iter()
            .map(|p| {
                let out: TxOut = deserialize(&hex(p)).expect("fixture prevout");
                json!({"amount": out.value.to_sat(), "script_pubkey": out.script_pubkey.as_bytes().to_lower_hex_string()})
            })
            .collect();
        let index = entry["index"].as_u64().expect("index") as usize;
        for (key, valid) in [("success", true), ("failure", false)] {
            let Some(spend) = entry.get(key) else {
                continue;
            };
            let mut tx = base.clone();
            tx.input[index].script_sig = ScriptBuf::from(hex(&spend["scriptSig"]));
            tx.input[index].witness = Witness::from_slice(
                &spend["witness"]
                    .as_array()
                    .expect("witness")
                    .iter()
                    .map(hex)
                    .collect::<Vec<_>>(),
            );
            requests.push(json!({
                "id": requests.len(),
                "op": "script_verify",
                "tx": serialize(&tx).to_lower_hex_string(),
                "index": index,
                "spent_outputs": spent,
                "flags": flags,
            }));
            want.push((
                entry["comment"].as_str().expect("comment").to_owned(),
                valid,
            ));
        }
    }
    assert!(
        want.iter().any(|(c, _)| c.starts_with("checkshrincs/")),
        "checkshrincs entries ran"
    );
    assert!(want.iter().any(|(_, valid)| !valid), "invalid spends ran");

    let mut child = Command::new(env!("CARGO_BIN_EXE_bcs-harness"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn bcs-harness");
    let mut stdin = child.stdin.take().expect("stdin");
    let writer = std::thread::spawn(move || {
        for r in requests {
            writeln!(stdin, "{r}").expect("write request");
        }
    });
    let lines = BufReader::new(child.stdout.take().expect("stdout")).lines();
    let mut answered = 0;
    for (line, (comment, valid)) in lines.zip(&want) {
        let resp: Value = serde_json::from_str(&line.expect("read")).expect("response json");
        assert_eq!(resp["ok"], true, "{comment}: {resp}");
        assert_eq!(resp["valid"], *valid, "{comment}: {resp}");
        answered += 1;
    }
    writer.join().expect("writer");
    assert!(child.wait().expect("bcs-harness exit").success());
    assert_eq!(answered, want.len());
}
