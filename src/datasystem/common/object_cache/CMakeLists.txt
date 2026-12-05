add_library(common_ub_port_health STATIC ub_port_health.cpp)
target_link_libraries(common_ub_port_health PUBLIC common_log common_util)

set(COMMON_BUFFER_SRCS
        buffer.cpp
        lock.cpp
        shm_guard.cpp
        urma_fallback_tcp_limiter.cpp
        ub_failure_classifier.cpp
        peer_ub_admission.cpp
        ub_health_summary_codec.cpp
        device_buffer.cpp
        buffer_composer.cpp
        object_append_state.cpp
        object_buffer.cpp)

set(COMMON_BUFFER_DEPEND_LIBS
        ${BRPC_LIBRARIES}
        ${SECUREC_LIBRARY}
        ${CLIENT_LIB}
        common_inject
        common_cuda_host_memory
        common_log
        common_util
        share_memory_protos
        )

set(COMMON_REF_SRCS object_ref_info.cpp)

set(COMMON_REF_DEPEND_LIBS
        ${TBB_LIBRARY}
        ${BRPC_LIBRARY}
        common_log
        common_util
        common_metrics
        common_shared_memory
        )

add_library(common_buffer STATIC ${COMMON_BUFFER_SRCS})
target_link_libraries(common_buffer PRIVATE ${COMMON_BUFFER_DEPEND_LIBS})
target_link_libraries(common_buffer PUBLIC common_ub_port_health)
add_dependencies(common_buffer posix_protos)

add_library(common_ref STATIC ${COMMON_REF_SRCS})
target_link_libraries(common_ref PRIVATE ${COMMON_REF_DEPEND_LIBS})
add_dependencies(common_ref posix_protos)
