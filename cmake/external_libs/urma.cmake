# Only SDK headers are needed at build time. UB loads the host UMDK at runtime.
set(URMA_PKG_URL "" CACHE STRING "URMA SDK archive URL (overrides the environment together with URMA_PKG_SHA256)")
set(URMA_PKG_SHA256 "" CACHE STRING "SHA-256 of the URMA SDK archive")

# Read both from one source. Do not persist environment overrides across configurations.
if ("${URMA_PKG_URL}" STREQUAL "" AND "${URMA_PKG_SHA256}" STREQUAL "")
    set(URMA_PKG_URL "$ENV{URMA_PKG_URL}")
    set(URMA_PKG_SHA256 "$ENV{URMA_PKG_SHA256}")
endif()
if (NOT "${URMA_PKG_URL}" STREQUAL "" OR NOT "${URMA_PKG_SHA256}" STREQUAL "")
    if (NOT URMA_PKG_URL OR "${URMA_PKG_SHA256}" STREQUAL "")
        message(FATAL_ERROR "Set URMA_PKG_URL and URMA_PKG_SHA256 together")
    endif()
    string(LENGTH "${URMA_PKG_SHA256}" _urma_sha_length)
    if (NOT _urma_sha_length EQUAL 64 OR NOT URMA_PKG_SHA256 MATCHES "^[0-9a-fA-F]+$")
        message(FATAL_ERROR "URMA_PKG_SHA256 must contain 64 hexadecimal characters")
    endif()
endif()

if (NOT "${DS_URMA_SDK_SHA256}" STREQUAL "${URMA_PKG_SHA256}")
    unset(URMA_INCLUDE_DIR CACHE)
    set(DS_URMA_SDK_SHA256 "${URMA_PKG_SHA256}" CACHE INTERNAL "Selected URMA SDK digest")
endif()

if (URMA_PKG_URL)
    set(DS_URMA_SOURCE downloaded)
    # Keep credentials, query parameters and local paths out of the generated install script.
    string(REGEX REPLACE "[?#].*$" "" _urma_path "${URMA_PKG_URL}")
    string(REGEX REPLACE "^[A-Za-z]+://[^/]*" "" _urma_path "${_urma_path}")
    get_filename_component(_urma_filename "${_urma_path}" NAME)
    if (NOT "${_urma_filename}" STREQUAL "")
        string(REGEX REPLACE "[^A-Za-z0-9._%+ -]" "_" _urma_filename "${_urma_filename}")
        set(DS_URMA_SOURCE "downloaded (${_urma_filename})")
    endif()
    download_lib_pkg(urma_pkg "${URMA_PKG_URL}" "${URMA_PKG_SHA256}")

    # Auto-locate include root: recursively find urma_api.h anchor
    file(GLOB_RECURSE _URMA_API_HEADER "${urma_pkg_SOURCE_DIR}/*urma_api.h")
    if (NOT _URMA_API_HEADER)
        message(FATAL_ERROR "urma_api.h not found in downloaded URMA package")
    endif()
    list(GET _URMA_API_HEADER 0 _first_header)
    get_filename_component(_include_src_dir ${_first_header} DIRECTORY)

    # Restructure headers into ub/umdk/urma/ to match #include <ub/umdk/urma/*.h>
    set(URMA_PREFIXED_INCLUDE_DIR "${CMAKE_BINARY_DIR}/third_party/urma_pkg_prefixed_include/${URMA_PKG_SHA256}")
    file(MAKE_DIRECTORY ${URMA_PREFIXED_INCLUDE_DIR}/ub/umdk/urma)
    file(COPY ${_include_src_dir}/
         DESTINATION ${URMA_PREFIXED_INCLUDE_DIR}/ub/umdk/urma
         FILES_MATCHING PATTERN "*.h")
    set(URMA_INCLUDE_LOCATION ${URMA_PREFIXED_INCLUDE_DIR})
else()
    set(DS_URMA_SOURCE system)
    message(STATUS "URMA_PKG_URL not set, using system-installed URMA SDK")
endif()

find_package(URMA REQUIRED)
include_directories(${URMA_INCLUDE_DIR})

add_definitions(-DUSE_URMA)
if (URMA_OVER_UB)
    message(STATUS "Build URMA over UB")
    add_definitions(-DURMA_OVER_UB)
endif()
