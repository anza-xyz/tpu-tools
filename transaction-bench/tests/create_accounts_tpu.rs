use {
    solana_commitment_config::CommitmentConfig,
    solana_keypair::Keypair,
    solana_rpc_client::nonblocking::rpc_client::RpcClient,
    solana_signer::{EncodableKey, Signer},
    solana_tpu_tools_common::{
        accounts_creator::create_tpu_transport,
        accounts_file::{create_file_persisted_accounts, read_accounts_file},
        cli::LeaderTracker,
    },
    std::{path::PathBuf, sync::Arc},
    tokio_util::sync::CancellationToken,
};

#[tokio::test]
#[ignore = "requires a user-managed local validator and TPU_TEST_* environment variables"]
async fn create_accounts_through_local_tpu() {
    agave_logger::setup_with_default("info");
    let rpc_url = std::env::var("TPU_TEST_RPC_URL").expect("set TPU_TEST_RPC_URL");
    let rpc = Arc::new(RpcClient::new_with_commitment(
        rpc_url,
        CommitmentConfig::finalized(),
    ));
    let address = match std::env::var("TPU_TEST_ADDRESS")
        .ok()
        .filter(|value| !value.is_empty())
    {
        Some(address) => address
            .parse()
            .expect("TPU_TEST_ADDRESS must be a TPU QUIC socket address"),
        None => {
            let identity = rpc
                .get_identity()
                .await
                .expect("failed to get local validator identity");
            rpc.get_cluster_nodes()
                .await
                .expect("failed to get cluster nodes")
                .into_iter()
                .find(|node| node.pubkey == identity.to_string())
                .and_then(|node| node.tpu_quic)
                .expect(
                    "RPC node has no advertised TPU QUIC address; set TPU_TEST_ADDRESS explicitly",
                )
        }
    };
    log::info!("Testing account creation through TPU QUIC at {address}");
    let authority = Keypair::read_from_file(
        std::env::var("TPU_TEST_AUTHORITY")
            .expect("set TPU_TEST_AUTHORITY to a funded keypair file"),
    )
    .unwrap();
    let accounts_path = PathBuf::from(
        std::env::var("TPU_TEST_ACCOUNTS_FILE")
            .expect("set TPU_TEST_ACCOUNTS_FILE to a new recovery file path"),
    );
    assert!(!accounts_path.exists(), "use a new accounts file path");
    let cancel = CancellationToken::new();
    let transport = create_tpu_transport(
        rpc.clone(),
        String::new(),
        LeaderTracker::PinnedLeaderTracker { address },
        "0.0.0.0:0".parse().unwrap(),
        None,
        1,
        1,
        cancel.clone(),
    )
    .await
    .unwrap();
    let result = create_file_persisted_accounts(
        rpc.clone(),
        authority,
        accounts_path.clone(),
        22,
        1_000_000,
        true,
        transport,
    )
    .await;
    cancel.cancel();
    result.unwrap();
    let accounts = read_accounts_file(accounts_path);
    assert_eq!(accounts.payers.len(), 22);
    for payer in accounts.payers {
        assert_eq!(rpc.get_balance(&payer.pubkey()).await.unwrap(), 1_000_000);
    }
}
