rbitcoin_store::skip_flushes_before_main!();

#[global_allocator]
static ALLOC: alloc_count::Counting = alloc_count::Counting;

mod alloc_count;

mod asmap;
mod ban;
mod cache;
mod catch_up_lease;
mod chain;
mod codec;
mod compact;
mod core_removals;
mod ephemeral;
mod error;
mod eviction;
mod fee_history;
mod fee_history_file;
mod finish_join;
mod i2p_native;
mod i2p_sam;
mod i2p_sam_control;
mod i2p_sam_wire;
mod inv_bucket;
mod joined_read;
mod lock_order;
mod log_burst;
mod mempool_removed;
mod mempool_reply;
mod mempool_sync;
mod most_work;
mod msg_decode;
mod net_permissions;
mod netaddr;
mod netgroup;
mod parent_req;
mod peer;
mod peer_dos;
mod peers;
mod perf_meter;
mod reactor;
mod root;
mod seeds;
mod service;
mod socks;
mod source_cap;
mod test_accept;
mod tip_accept;
mod tx_relay;
mod unconfirmed_script;
mod v1;
mod v2;
mod versionbits_warn;
mod write_deadline;
mod zmq_sequence;

/// Admit through [`rbitcoin_net::MempoolHub::accept_tx_from_async`], the async
/// path that peer relay and local submits ship. The task runs on a suite
/// runtime and the caller blocks until it returns, so plain tests and
/// `#[tokio::test]` tasks can both call it.
pub(crate) trait Admit {
    fn admit_from(
        &self,
        tx: &bitcoin::Transaction,
        origin: rbitcoin_net::TxOrigin,
    ) -> Result<rbitcoin_net::AcceptResult, rbitcoin_net::AcceptError>;

    fn admit(
        &self,
        tx: &bitcoin::Transaction,
    ) -> Result<rbitcoin_net::AcceptResult, rbitcoin_net::AcceptError> {
        self.admit_from(tx, rbitcoin_net::TxOrigin::Relay(None))
    }
}

impl Admit for std::sync::Arc<rbitcoin_net::MempoolHub> {
    fn admit_from(
        &self,
        tx: &bitcoin::Transaction,
        origin: rbitcoin_net::TxOrigin,
    ) -> Result<rbitcoin_net::AcceptResult, rbitcoin_net::AcceptError> {
        let hub = std::sync::Arc::clone(self);
        let tx = tx.clone();
        let run = move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("admit runtime")
                .block_on(hub.accept_tx_from_async(tx, origin))
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            std::thread::spawn(run).join().expect("admit thread")
        } else {
            run()
        }
    }
}

/// Mine through [`rbitcoin_net::chain::ChainHub::generate_to_script_for_rpc_async`],
/// the path RPC `generate*` ships. The task runs on a suite runtime and the
/// caller blocks until it returns, so a plain test thread can call it.
pub(crate) trait Mine {
    fn mine(
        &self,
        nblocks: u32,
        script_pubkey: bitcoin::ScriptBuf,
        txs: Vec<bitcoin::Transaction>,
    ) -> Result<Vec<bitcoin::BlockHash>, rbitcoin_net::error::NetError>;
}

impl Mine for std::sync::Arc<rbitcoin_net::chain::ChainHub> {
    fn mine(
        &self,
        nblocks: u32,
        script_pubkey: bitcoin::ScriptBuf,
        txs: Vec<bitcoin::Transaction>,
    ) -> Result<Vec<bitcoin::BlockHash>, rbitcoin_net::error::NetError> {
        static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
        let rt = RT.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("mine runtime")
        });
        let hub = std::sync::Arc::clone(self);
        let (tx, rx) = std::sync::mpsc::channel();
        rt.spawn(async move {
            let mined = hub
                .generate_to_script_for_rpc_async(nblocks, script_pubkey, txs, false)
                .await;
            // Release the clone before the caller wakes, so it can unwrap.
            drop(hub);
            let _ = tx.send(mined);
        });
        rx.recv().expect("mine task")
    }
}
