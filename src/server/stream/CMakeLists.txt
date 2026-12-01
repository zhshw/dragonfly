add_library(stream_wire listener.cc nats_session.cc protocol.cc subject_mapping.cc)
target_link_libraries(stream_wire PRIVATE dfly_folly_io OpenSSL::Crypto TRDP::jsoncons absl::statusor absl::strings absl::time)

add_library(dfly_stream lease_credits.cc slot_move.cc slot_move_driver.cc queue_state.cc queue_snapshot.cc partition_router.cc queue_node.cc
            ../lock_tag.cc)
cxx_link(dfly_stream dfly_raft_transport redis_lib stream_wire OpenSSL::Crypto)
add_executable(streamd stream_main.cc ../process_init.cc ../version.cc)
cxx_link(streamd dfly_stream base TRDP::mimalloc2)
helio_cxx_test(queue_state_test dfly_stream LABELS DFLY)
helio_cxx_test(nats_session_test dfly_stream LABELS DFLY)
helio_cxx_test(partition_rpc_test dfly_raft LABELS DFLY)
