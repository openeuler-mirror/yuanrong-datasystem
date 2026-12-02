add_subdirectory(mmap_manager)
if (NOT DS_BUILD_STATIC_SDK)
    add_subdirectory(cluster_query)
    add_subdirectory(cluster_admin)
endif()

list(APPEND CLIENT_SRCS
        worker_api/client_worker_common_api.cpp
        worker_api/listen_worker.cpp
        mmap_manager/mmap_manager.cpp
        client_flags_monitor.cpp
        service_discovery.cpp
        context/context.cpp
        ../common/flags/kv_client_config.cpp
        object_cache/client_worker_api/client_worker_base_api.cpp
        object_cache/client_worker_api/client_worker_remote_api.cpp
        object_cache/exist_handler.cpp
        object_cache/object_client.cpp
        object_cache/object_client_impl.cpp
        object_cache/hixl_device_client.cpp
        object_cache/worker_failover.cpp
        object_cache/direct_receive_buffer_owner.cpp
        object_cache/client_memory_ref_table.cpp
        hetero_cache/device/client_device_object_manager.cpp
        hetero_cache/device/p2p_subscribe.cpp
        hetero_cache/device/comm_factory.cpp
        hetero_cache/device/future.cpp
        hetero_cache/device/device_memory_unit.cpp
        hetero_cache/device/hccl_comm_mgr.cpp
        kv_cache/read_only_buffer.cpp
        kv_cache/kv_client.cpp
        hetero_cache/hetero_client.cpp
        object_cache/transport/transport_advisor.cpp
        object_cache/transport/transport_phase_latency_recorder.cpp
        object_cache/transport/common/deadline_retry.cpp
        object_cache/transport/metadata/object_metadata_client.cpp
        object_cache/transport/object_read/object_read_flow.cpp
        object_cache/transport/object_read/replica_reader.cpp
        object_cache/transport/transport_layer.cpp
        object_cache/transport/worker_snapshot.cpp
        object_cache/transport/data_plane/data_plane_executor.cpp
        object_cache/transport/data_plane/client_ub_probe_cooldown.cpp
        object_cache/transport/data_plane/data_plane_manager.cpp
        object_cache/transport/data_plane/shm_connection.cpp
        object_cache/transport/data_plane/shm_receive_buffer_owner.cpp
        object_cache/transport/data_plane/shm_send_buffer_owner.cpp
        object_cache/transport/data_plane/tcp_transporter.cpp
        object_cache/transport/data_plane/ub_connection.cpp
        object_cache/transport/data_plane/ub_transporter.cpp
        object_cache/transport/rpc/exist_request_builder.cpp
        object_cache/transport/rpc/mset_request_builder.cpp
        object_cache/object_control_rpc_client.cpp
        object_cache/transport/rpc/set_request_builder.cpp
        object_cache/transport/rpc/worker_rpc_dispatcher.cpp
        object_cache/transport/rpc/worker_rpc_client.cpp
        object_cache/routing/broken_filter.cpp
        object_cache/routing/client_read_bandwidth_scheduler.cpp
        object_cache/routing/hash_ring_refresher.cpp
        object_cache/routing/routing.cpp
        object_cache/routing/routing_rpc_client.cpp
        object_cache/routing/state_filter.cpp
        object_cache/routing/ub_health_filter.cpp
        object_cache/routing/worker_router.cpp
        object_cache/routing/worker_ub_health_registry.cpp)

list(APPEND STREAM_CLIENT_SRCS
        stream_cache/client_worker_api.cpp
        stream_cache/client_base_impl.cpp
        stream_cache/consumer.cpp
        stream_cache/consumer_impl.cpp
        stream_cache/producer.cpp
        stream_cache/producer_impl.cpp
        stream_cache/stream_client.cpp
        stream_cache/stream_client_impl.cpp
        stream_cache/producer_consumer_worker_api.cpp)

if (BUILD_STREAM_CACHE)
    list(APPEND CLIENT_SRCS ${STREAM_CLIENT_SRCS})
endif()

list(APPEND CLIENT_DEPEND_LIBS
        ${SECUREC_LIBRARY}
        ${TBB_LIBRARY}
        protobuf::libprotobuf
        token
        ak_sk_signature
        common_buffer
        common_event_loop
        common_log
        common_metrics
        common_perf
        common_shm_unit_info
        common_util
        common_request_context
        common_immutable_string
        string_ref
        nlohmann_json::nlohmann_json
        posix_protos_client
        share_memory_protos_client
        common_log_proto
        worker_object_protos_client
        master_object_protos_client
        common_device
        common_shared_memory
        client_mmap_static
        common_rdma
        common_parallel
        common_coordinator_store
        static_coordinator_discovery
        coordinator_protos_client
        cluster_membership_codec_client
        cluster_topology_keyspace
        remote_ub_port_health_verifier
        client_mmap_static
        ${BRPC_LIBRARIES}
        gRPC::grpc++
        common_etcd_client
        worker_transport_api
        cluster_topology_protos_client)

if (BUILD_STREAM_CACHE)
    list(APPEND CLIENT_DEPEND_LIBS
            common_sc
            worker_stream_protos_client)
endif()

if (BUILD_HETERO_NPU)
    list(APPEND CLIENT_DEPEND_LIBS common_acl_device)
endif()

if (BUILD_HETERO_GPU)
    list(APPEND CLIENT_DEPEND_LIBS common_cuda_device)
endif()

if (ENABLE_PERF)
    file(GLOB_RECURSE PERF_CLIENT_SRC RELATIVE ${CMAKE_CURRENT_SOURCE_DIR} perf_client/*.cpp )
    list(APPEND CLIENT_SRCS ${PERF_CLIENT_SRC})
    list(APPEND CLIENT_DEPEND_LIBS perf_posix_protos_client)
endif ()

add_library(datasystem_static STATIC ${CLIENT_SRCS})
target_link_libraries(datasystem_static PRIVATE "${CLIENT_DEPEND_LIBS}")
if (DS_BUILD_STATIC_SDK)
    return()
endif()

# shared library for user.
add_library(datasystem SHARED ${CLIENT_SRCS})
target_compile_options(datasystem PRIVATE "-fvisibility=hidden")
target_link_libraries(datasystem PRIVATE "${CLIENT_DEPEND_LIBS}")
add_custom_command(TARGET datasystem POST_BUILD
    COMMAND ${CMAKE_COMMAND}
        -D ELF_FILE=$<TARGET_FILE:datasystem>
        -D ELF_ROLE=CORE
        -P ${CMAKE_SOURCE_DIR}/cmake/tests/check_datasystem_cann_needed.cmake
    COMMENT "Checking that libdatasystem.so has no direct CANN dependencies"
    VERBATIM)

if (BUILD_WITH_URMA)
    # Let the linker resolve liburma's transitive DT_NEEDED deps (liburma_common,
    # libtpsa, libummu, etc.) in the URMA lib dir without linking them explicitly.
    target_link_directories(datasystem PRIVATE ${URMA_LIB_LOCATION})
    target_link_options(datasystem PRIVATE "-Wl,-rpath-link,${URMA_LIB_LOCATION}")
    # URMA .so files are pre-built; some have undefined symbols (e.g. ub_str_to_*
    # in libtpsa.so) not declared in their DT_NEEDED. Allow undefined symbols in
    # shared lib deps so link succeeds; these are resolved at runtime via rpath.
    target_link_options(datasystem PRIVATE "-Wl,--allow-shlib-undefined")
endif()

if (BUILD_PIPLN_H2D)
    target_link_libraries(datasystem_static PRIVATE os_transport_pipeline)
    target_link_libraries(datasystem PRIVATE os_transport_pipeline)
endif()

add_custom_target(clean_datasystem_rpath
    COMMAND ${CMAKE_COMMAND} -D "BIN_FILE=$<TARGET_FILE:datasystem>" -P "${CMAKE_SOURCE_DIR}/cmake/scripts/CleanBuildRpath.cmake"
    COMMENT "Cleaning RPATH for datasystem.so"
)

add_dependencies(clean_datasystem_rpath dsbench_cpp)

list(APPEND ROUTER_CLIENT_SRCS
        router_client.cpp)

list(APPEND ROUTER_CLIENT_DEPEND_LIBS
        cluster_topology
        common_coordinator_store
        static_coordinator_discovery
        common_util)

# static library for ut.
add_library(ds_router_client_static STATIC ${ROUTER_CLIENT_SRCS})
target_link_libraries(ds_router_client_static PRIVATE "${ROUTER_CLIENT_DEPEND_LIBS}")

# shared library for user.
add_library(ds_router_client SHARED ${ROUTER_CLIENT_SRCS})
target_compile_options(ds_router_client PRIVATE "-fvisibility=hidden")
target_link_libraries(ds_router_client PRIVATE "${ROUTER_CLIENT_DEPEND_LIBS}")

add_dependencies(datasystem_static
        share_memory_protos_client
        posix_protos_client
        worker_object_protos_client
        master_object_protos_client)

add_dependencies(datasystem
        share_memory_protos_client
        posix_protos_client
        worker_object_protos_client
        master_object_protos_client)

if (BUILD_STREAM_CACHE)
    add_dependencies(datasystem_static worker_stream_protos_client)
    add_dependencies(datasystem worker_stream_protos_client)
endif()
