use mesh_core::transfer::{compute_transfer_id, hash_file_blake3, total_chunks_for};
use mesh_core::{MeshNode, NodeConfig};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tempfile::TempDir;

fn test_node_config(name: &str, root: &TempDir, chunk_size: u32) -> NodeConfig {
    let mut cfg = NodeConfig::new(
        name.to_string(),
        root.path().join("data"),
        root.path().join("receive"),
    );
    cfg.share_dir = Some(root.path().join("shared"));
    cfg.quic_port = 0; // Ephemeral port for deterministic parallel tests
    cfg.enable_discovery = false;
    cfg.chunk_size = chunk_size;
    cfg
}

fn loopback_addr_for(node: &MeshNode) -> SocketAddr {
    let port = node.local_addr().unwrap().port();
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

#[tokio::test]
async fn rejects_public_internet_ip_immediately() {
    let dir = TempDir::new().unwrap();
    let node = MeshNode::start(test_node_config("NodeA", &dir, 64 * 1024))
        .await
        .unwrap();

    let public_addr: SocketAddr = "8.8.8.8:7777".parse().unwrap();
    let err = node.pair_with(public_addr, "123456").await.unwrap_err();
    assert!(
        err.to_string().contains("not an allowed local/LAN IP"),
        "unexpected error: {err}"
    );
    node.shutdown();
}

#[tokio::test]
async fn pair_send_dedup_resume_and_pull_end_to_end() {
    let dir_a = TempDir::new().unwrap();
    let dir_b = TempDir::new().unwrap();

    let chunk_size = 64 * 1024u32; // 64 KiB chunks for fast multi-chunk testing
    let node_a = MeshNode::start(test_node_config("LinuxBox", &dir_a, chunk_size))
        .await
        .unwrap();
    let node_b = MeshNode::start(test_node_config("WindowsPC", &dir_b, chunk_size))
        .await
        .unwrap();

    let addr_a = loopback_addr_for(&node_a);

    // Prepare a 300 KiB deterministic file (> 4 chunks)
    let src_file = dir_b.path().join("dataset.bin");
    let data: Vec<u8> = (0..(300 * 1024)).map(|i| ((i * 31 + 7) % 251) as u8).collect();
    tokio::fs::write(&src_file, &data).await.unwrap();

    // 1. Unpaired send must be rejected
    let unpaired_err = node_b.send_path(addr_a, &src_file).await.unwrap_err();
    assert!(
        unpaired_err.to_string().contains("not paired"),
        "expected unpaired rejection, got: {unpaired_err}"
    );

    // 2. Wrong pairing code rejected
    let bad_pair = node_b.pair_with(addr_a, "000000").await;
    assert!(bad_pair.is_err());

    // 3. Valid 6-digit pairing code succeeds
    let (code, _) = node_a.pairing.current_code();
    let paired = node_b.pair_with(addr_a, &code).await.unwrap();
    assert_eq!(paired.device_id, node_a.identity.device_id);
    assert!(node_a.trust_store.is_trusted(&node_b.identity.device_id));
    assert!(node_b.trust_store.is_trusted(&node_a.identity.device_id));

    // 4. Full multi-chunk transfer succeeds and matches BLAKE3
    let summaries = node_b.send_path(addr_a, &src_file).await.unwrap();
    assert_eq!(summaries.len(), 1);
    let s = &summaries[0];
    assert_eq!(s.total_size, data.len() as u64);
    assert_eq!(s.bytes_transferred, data.len() as u64);
    assert!(!s.skipped_existing);
    assert!(!s.resumed);

    let received_path = dir_a.path().join("receive").join("dataset.bin");
    let received_bytes = tokio::fs::read(&received_path).await.unwrap();
    assert_eq!(received_bytes, data);

    // 5. Re-sending identical file triggers instant LAN dedup (0 bytes transferred)
    let dedup_summaries = node_b.send_path(addr_a, &src_file).await.unwrap();
    assert!(dedup_summaries[0].skipped_existing);
    assert_eq!(dedup_summaries[0].bytes_transferred, 0);

    // 6. Simulate interrupted partial transfer on Node A and verify resume sends only missing chunks
    tokio::fs::remove_file(&received_path).await.unwrap();
    let (total_size, file_hash) = hash_file_blake3(&src_file).await.unwrap();
    let total_chunks = total_chunks_for(total_size, chunk_size);
    let transfer_id = compute_transfer_id("dataset.bin", total_size, &file_hash);
    let tid_key: String = transfer_id.chars().take(32).collect();

    let tmp_dir = dir_a.path().join("receive").join(".lmesh-tmp");
    tokio::fs::create_dir_all(&tmp_dir).await.unwrap();

    // Pre-populate first 2 chunks into .part and mark them received in .lmeshmeta
    let mut partial = vec![0u8; data.len()];
    let prefilled_bytes = (2 * chunk_size) as usize;
    partial[..prefilled_bytes].copy_from_slice(&data[..prefilled_bytes]);
    tokio::fs::write(tmp_dir.join(format!("{tid_key}.part")), &partial)
        .await
        .unwrap();

    let mut received_flags = vec![false; total_chunks as usize];
    received_flags[0] = true;
    received_flags[1] = true;
    let meta_json = serde_json::json!({
        "transfer_id": transfer_id,
        "relative_path": "dataset.bin",
        "total_size": total_size,
        "chunk_size": chunk_size,
        "total_chunks": total_chunks,
        "file_blake3": file_hash,
        "received": received_flags,
    });
    tokio::fs::write(
        tmp_dir.join(format!("{tid_key}.lmeshmeta")),
        serde_json::to_vec(&meta_json).unwrap(),
    )
    .await
    .unwrap();

    let resume_summaries = node_b.send_path(addr_a, &src_file).await.unwrap();
    let rs = &resume_summaries[0];
    assert!(rs.resumed, "expected resumed=true");
    assert_eq!(rs.bytes_transferred, (data.len() - prefilled_bytes) as u64);
    assert_eq!(rs.chunks_sent_or_received, total_chunks - 2);
    assert_eq!(tokio::fs::read(&received_path).await.unwrap(), data);

    // 7. Directory push (nested files)
    let folder = dir_b.path().join("album");
    tokio::fs::create_dir_all(folder.join("sub")).await.unwrap();
    tokio::fs::write(folder.join("a.txt"), b"hello localmesh").await.unwrap();
    tokio::fs::write(folder.join("sub").join("b.txt"), b"zero cellular data").await.unwrap();
    let dir_summaries = node_b.send_path(addr_a, &folder).await.unwrap();
    assert_eq!(dir_summaries.len(), 2);
    assert_eq!(
        tokio::fs::read_to_string(dir_a.path().join("receive/album/sub/b.txt"))
            .await
            .unwrap(),
        "zero cellular data"
    );

    // 8. Pull mode: list & pull from Node A's shared directory
    let shared_file = dir_a.path().join("shared").join("docs").join("guide.txt");
    tokio::fs::create_dir_all(shared_file.parent().unwrap()).await.unwrap();
    tokio::fs::write(&shared_file, b"offline shared guide").await.unwrap();

    let entries = node_b.list_remote_shared(addr_a).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].relative_path, "docs/guide.txt");

    let pull_dest = dir_b.path().join("pulled");
    let pull_summary = node_b
        .pull_remote_file(addr_a, "docs/guide.txt", &pull_dest)
        .await
        .unwrap();
    assert_eq!(pull_summary.total_size, 20);
    assert_eq!(
        tokio::fs::read_to_string(pull_dest.join("docs/guide.txt"))
            .await
            .unwrap(),
        "offline shared guide"
    );

    node_a.shutdown();
    node_b.shutdown();
}

#[tokio::test]
async fn small_file_batch_and_parallel_streams_end_to_end() {
    let dir_a = TempDir::new().unwrap();
    let dir_b = TempDir::new().unwrap();

    let chunk_size = 64 * 1024u32;
    let node_a = MeshNode::start(test_node_config("Receiver", &dir_a, chunk_size))
        .await
        .unwrap();
    let node_b = MeshNode::start(test_node_config("Sender", &dir_b, chunk_size))
        .await
        .unwrap();
    let addr_a = loopback_addr_for(&node_a);

    let (code, _) = node_a.pairing.current_code();
    node_b.pair_with(addr_a, &code).await.unwrap();

    // 1. Small-file pipelined batching: 30 small files sent on a single QUIC stream
    let small_dir = dir_b.path().join("many_small");
    tokio::fs::create_dir_all(&small_dir).await.unwrap();
    for i in 0..30 {
        tokio::fs::write(
            small_dir.join(format!("note_{i:02}.txt")),
            format!("small-file-payload-{i}"),
        )
        .await
        .unwrap();
    }
    let batch_summaries = node_b.send_path(addr_a, &small_dir).await.unwrap();
    assert_eq!(batch_summaries.len(), 30);
    assert!(
        batch_summaries.iter().all(|s| s.batched),
        "expected all 30 small files to use SmallFileBatch stream"
    );
    assert_eq!(
        tokio::fs::read_to_string(dir_a.path().join("receive/many_small/note_29.txt"))
            .await
            .unwrap(),
        "small-file-payload-29"
    );

    // 2. Large file (> 1 MiB) exercises parallel multi-stream QUIC chunk workers
    let big_file = dir_b.path().join("big_video.bin");
    let big_data: Vec<u8> = (0..(1280 * 1024))
        .map(|i| ((i * 17 + 13) % 253) as u8)
        .collect();
    tokio::fs::write(&big_file, &big_data).await.unwrap();

    let big_summaries = node_b.send_path(addr_a, &big_file).await.unwrap();
    assert_eq!(big_summaries.len(), 1);
    assert!(
        big_summaries[0].parallel_streams_used > 1,
        "expected parallel QUIC streams > 1, got {}",
        big_summaries[0].parallel_streams_used
    );
    assert_eq!(
        tokio::fs::read(dir_a.path().join("receive/big_video.bin"))
            .await
            .unwrap(),
        big_data
    );

    node_a.shutdown();
    node_b.shutdown();
}

#[tokio::test]
async fn broadcast_1_to_n_p2p_swarm_relay_and_fallback() {
    let dir_src = TempDir::new().unwrap();
    let dir_p1 = TempDir::new().unwrap();
    let dir_p2 = TempDir::new().unwrap();

    let chunk_size = 64 * 1024u32;
    let src = MeshNode::start(test_node_config("SourcePC", &dir_src, chunk_size))
        .await
        .unwrap();
    let p1 = MeshNode::start(test_node_config("Peer1", &dir_p1, chunk_size))
        .await
        .unwrap();
    let p2 = MeshNode::start(test_node_config("Peer2", &dir_p2, chunk_size))
        .await
        .unwrap();

    let addr_p1 = loopback_addr_for(&p1);
    let addr_p2 = loopback_addr_for(&p2);

    // Pair Source <-> Peer1 and Source <-> Peer2
    let (c1, _) = p1.pairing.current_code();
    src.pair_with(addr_p1, &c1).await.unwrap();
    let (c2, _) = p2.pairing.current_code();
    src.pair_with(addr_p2, &c2).await.unwrap();

    // Pair Peer1 <-> Peer2 so they can exchange chunks directly over LAN P2P
    let (c2_again, _) = p2.pairing.current_code();
    p1.pair_with(addr_p2, &c2_again).await.unwrap();

    // Create a 6-chunk file (384 KiB)
    let file_path = dir_src.path().join("swarm_release.iso");
    let payload: Vec<u8> = (0..(6 * 64 * 1024))
        .map(|i| ((i * 29 + 3) % 249) as u8)
        .collect();
    tokio::fs::write(&file_path, &payload).await.unwrap();

    let report = src
        .broadcast_path(&[addr_p1, addr_p2], &file_path)
        .await
        .unwrap();

    assert_eq!(report.peer_count, 2);
    assert_eq!(report.total_logical_bytes, (payload.len() * 2) as u64);
    assert_eq!(
        report.source_bytes_uploaded,
        payload.len() as u64,
        "source should upload each chunk only ONCE across the 2-peer swarm!"
    );
    assert_eq!(
        report.p2p_relayed_chunks, 6,
        "Peer1 and Peer2 should have relayed 3 chunks each directly (6 total)"
    );
    assert_eq!(
        tokio::fs::read(dir_p1.path().join("receive/swarm_release.iso"))
            .await
            .unwrap(),
        payload
    );
    assert_eq!(
        tokio::fs::read(dir_p2.path().join("receive/swarm_release.iso"))
            .await
            .unwrap(),
        payload
    );

    // Test fallback when siblings are NOT paired with each other
    let dir_p3 = TempDir::new().unwrap();
    let p3 = MeshNode::start(test_node_config("IsolatedPeer3", &dir_p3, chunk_size))
        .await
        .unwrap();
    let addr_p3 = loopback_addr_for(&p3);
    let (c3, _) = p3.pairing.current_code();
    src.pair_with(addr_p3, &c3).await.unwrap();

    let file2 = dir_src.path().join("fallback_test.bin");
    let payload2: Vec<u8> = (0..(4 * 64 * 1024)).map(|i| (i % 200) as u8).collect();
    tokio::fs::write(&file2, &payload2).await.unwrap();

    // p1 and p3 are NOT paired with each other; coordinator must automatically top up missing chunks
    let fallback_report = src
        .broadcast_path(&[addr_p1, addr_p3], &file2)
        .await
        .unwrap();
    assert_eq!(fallback_report.peer_count, 2);
    assert_eq!(
        tokio::fs::read(dir_p1.path().join("receive/fallback_test.bin"))
            .await
            .unwrap(),
        payload2
    );
    assert_eq!(
        tokio::fs::read(dir_p3.path().join("receive/fallback_test.bin"))
            .await
            .unwrap(),
        payload2
    );

    src.shutdown();
    p1.shutdown();
    p2.shutdown();
    p3.shutdown();
}
