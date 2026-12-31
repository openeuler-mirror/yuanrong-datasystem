# brpc 1.15.0 - the RPC transport
# Depends on: gflags, leveldb, protobuf, openssl (all provided by this project's third-party tree).
set(brpc_VERSION 1.15.0)
if (NOT "$ENV{DS_LOCAL_LIBS_DIR}" STREQUAL "")
    set(brpc_URL "$ENV{DS_LOCAL_LIBS_DIR}/opensource_third_party/1.15.0.tar.gz")
else()
    set(brpc_URL "https://mirrors.aliyun.com/apache/brpc/1.15.0/apache-brpc-1.15.0-src.tar.gz")
endif()
set(brpc_SHA256 "0bc8c2aee810c96e6c77886f828fbfdf32ae353ce997eb46f2772c0088010c35")

# Force cache invalidation when any of brpc's dependencies move.
set(brpc_EXTRA_MSGS
    ${gflags_ROOT}
    ${leveldb_ROOT}
    ${Protobuf_ROOT}
    ${OPENSSL_ROOT_DIR}
    ${ZLIB_ROOT})

# Tell brpc's cmake to find the project's own third-party installs of gflags/leveldb/protobuf/openssl
# so brpc links against the exact same versions as the rest of the project (avoid ABI mismatches).
# The project's installed protobuf exposes protobuf-config.cmake in lib64/cmake/protobuf; without
# pointing brpc at it, brpc's find_package(Protobuf) finds the system /usr/include protobuf 3.14
# which is ABI-incompatible with the project's 4.25.5.
if (EXISTS ${Protobuf_ROOT}/lib64/cmake/protobuf)
    set(_BRPC_PROTOBUF_CMAKE_DIR ${Protobuf_ROOT}/lib64/cmake/protobuf)
else()
    set(_BRPC_PROTOBUF_CMAKE_DIR ${Protobuf_ROOT}/lib/cmake/protobuf)
endif()
set(_BRPC_PREFIX_PATH
    "${gflags_ROOT}"
    "${gflags_PKG_PATH}"
    "${leveldb_ROOT}"
    "${leveldb_PKG_PATH}"
    "${_BRPC_PROTOBUF_CMAKE_DIR}"
    "${absl_PKG_PATH}"
    "${OPENSSL_ROOT_DIR}")

# brpc regenerates its *.pb.h via PROTOBUF_PROTOC_EXECUTABLE inside its own cmake; if it falls
# back to the system /usr/bin/protoc (here 3.14, incompatible with the project's protobuf 4.25.5
# headers) the installed brpc/*.pb.h files end up using removed macros like PROTOBUF_NAMESPACE_OPEN
# and fail to compile downstream. Pin it to the project's protoc explicitly.
set(_BRPC_PROTOC_EXECUTABLE ${Protobuf_ROOT}/bin/protoc)
if (EXISTS ${Protobuf_ROOT}/lib64/libprotoc.so)
    set(_BRPC_PROTOC_LIB ${Protobuf_ROOT}/lib64/libprotoc.so)
else()
    set(_BRPC_PROTOC_LIB ${Protobuf_ROOT}/lib/libprotoc.so)
endif()
if (EXISTS ${Protobuf_ROOT}/lib64/libprotobuf.so)
    set(_BRPC_PROTOBUF_LIB ${Protobuf_ROOT}/lib64/libprotobuf.so)
else()
    set(_BRPC_PROTOBUF_LIB ${Protobuf_ROOT}/lib/libprotobuf.so)
endif()
# KVTEST_BUILD_STATIC: protobuf is built as static (.a, not .so). brpc's cmake
# hardcodes libprotobuf.so / libprotoc.so paths via PROTOBUF_LIBRARIES /
# PROTOC_LIB — redirect to the .a files so brpc's internal tools (protoc-gen-*)
# link against the static archive instead of a non-existent .so.
# Glob ALL .a files from protobuf's install dir — protobuf 28.x installs
# libprotobuf.a, libprotoc.a, and potentially libutf8_range.a / libupb.a
# as separate static archives. libprotobuf.a references utf8_range symbols
# (utf8_range::IsStructurallyValid for UTF-8 field validation) but the
# linker only pulls .o files from .a archives that resolve undefined
# symbols, so passing all .a files is safe and ensures transitive deps
# are satisfied. The exact set of .a files varies across protobuf versions;
# globbing avoids hardcoding names that might not match.
if (KVTEST_BUILD_STATIC)
    # _BRPC_PROTOBUF_LIB: single path to libprotobuf.a (for FILEPATH vars and
    # PROTOBUF_LIBRARIES — FindProtobuf.cmake / protobuf-config.cmake expect a
    # single library path, not a list).
    set(_BRPC_PROTOBUF_LIB "${Protobuf_LIB_PATH}/libprotobuf.a")
    # _BRPC_PROTOC_LIB: single path to libprotoc.a (for FILEPATH vars like
    # Protobuf_PROTOC_LIBRARY).
    set(_BRPC_PROTOC_LIB "${Protobuf_LIB_PATH}/libprotoc.a")
    # --whole-archive only for archives with circular deps (protoc↔protobuf↔upb).
    # Skip libprotobuf-lite.a (subset of libprotobuf.a → duplicate symbols) and
    # libutf8_range.a/libutf8_validity.a (utf8_validity is a superset of utf8_range
    # → duplicate symbols). These are pulled in by normal archive resolution
    # AFTER the --whole-archive block (listed as plain .a files after
    # --no-whole-archive).
    set(_PROTOBUF_WHOLE_A
        "${Protobuf_LIB_PATH}/libprotobuf.a"
        "${Protobuf_LIB_PATH}/libprotoc.a"
        "${Protobuf_LIB_PATH}/libupb.a")
    string(REPLACE ";" " " _PROTOBUF_WHOLE_A_SPACES "${_PROTOBUF_WHOLE_A}")
    set(_KVTEST_STATIC_LDFLAGS "-Wl,--whole-archive ${_PROTOBUF_WHOLE_A_SPACES} -Wl,--no-whole-archive ${Protobuf_LIB_PATH}/libutf8_range.a ${Protobuf_LIB_PATH}/libutf8_validity.a ${Protobuf_LIB_PATH}/libprotobuf-lite.a")
endif()

if (DS_BUILD_STATIC_SDK)
    set(_BRPC_PROTOBUF_LIB "${Protobuf_LIB_PATH}/libprotobuf.a")
    set(_BRPC_PROTOC_LIB "${Protobuf_LIB_PATH}/libprotoc.a")
endif()

set(brpc_CMAKE_OPTIONS
    -DCMAKE_BUILD_TYPE:STRING=Release
    -DCMAKE_POSITION_INDEPENDENT_CODE:BOOL=ON
    -DBUILD_SHARED_LIBS:BOOL=ON
    -DWITH_BRPC_SHARED_LIB:BOOL=ON
    -DWITH_GLOG:BOOL=OFF
    -DBUILD_UNIT_TESTS:BOOL=OFF
    -DBUILD_BENCHMARK:BOOL=OFF
    -DBUILD_BRPC_TOOLS:BOOL=OFF
    -DDOWNLOAD_GTEST:BOOL=OFF
    -DWITH_DEBUG_SYMBOL:BOOL=OFF
    # brpc's CMakeLists.txt uses bare find_path/find_library (no PATHS arg) for
    # GFLAGS (FindGFLAGS.cmake:20-25), LEVELDB (CMakeLists.txt:226-227),
    # and PROTOC_LIB (CMakeLists.txt:270). On clean CI (no system packages),
    # these fail. Pass CMAKE_INCLUDE_PATH/CMAKE_LIBRARY_PATH — standard vars
    # that ALL find_path/find_library always search.
    -DCMAKE_INCLUDE_PATH:PATH=${gflags_INCLUDE_DIR};${leveldb_INCLUDE_DIR}
    -DCMAKE_LIBRARY_PATH:PATH=${gflags_LIB_DIR};${leveldb_LIB_DIR}
    -DGFLAGS_INCLUDE_PATH:PATH=${gflags_INCLUDE_DIR}
    -DGFLAGS_LIBRARY:FILEPATH=${gflags_LIBRARY}
    -DGFLAGS_ROOT:PATH=${gflags_ROOT}
    -DLEVELDB_INCLUDE_PATH:PATH=${leveldb_INCLUDE_DIR}
    -DLEVELDB_LIB:FILEPATH=${leveldb_LIBRARY}
    -DZLIB_LIB:FILEPATH=${ZLIB_LIBRARIES}
    -DCMAKE_PREFIX_PATH:PATH="${_BRPC_PREFIX_PATH}"
    -DProtobuf_DIR:PATH=${_BRPC_PROTOBUF_CMAKE_DIR}
    -Dabsl_DIR:PATH=${absl_PKG_PATH}
    -Dgflags_DIR:PATH=${gflags_PKG_PATH}
    -Dleveldb_DIR:PATH=${leveldb_PKG_PATH}
    -DOPENSSL_ROOT_DIR:PATH=${OPENSSL_ROOT_DIR}
    # brpc's CMakeLists.txt reads the lowercase PROTOBUF_INCLUDE_DIRS / PROTOBUF_LIBRARIES / PROTOC_LIB
    # (set by FindProtobuf.cmake). The project's installed protobuf uses the modern target-based
    # protobuf-config.cmake that does NOT define those lowercase vars, so brpc ends up with empty
    # protobuf include paths and a system /usr/lib64 protoc. Pass them explicitly so brpc picks
    # the project's 4.25.5 protobuf instead of the system 3.14 (otherwise its regenerated *.pb.h
    # files reference headers like generated_message_tctable_decl.h that only exist in 4.x).
    -Dprotobuf_MODULE_COMPATIBLE:BOOL=ON
    -DCMAKE_DISABLE_FIND_PACKAGE_Protobuf:BOOL=OFF
    -DPROTOBUF_INCLUDE_DIRS:PATH=${Protobuf_INCLUDE_DIR}
    -DPROTOBUF_LIBRARIES:STRING=${_BRPC_PROTOBUF_LIB}
    -DPROTOBUF_PROTOC_EXECUTABLE:FILEPATH=${_BRPC_PROTOC_EXECUTABLE}
    -DPROTOBUF_PROTOC_LIBRARY:FILEPATH=${_BRPC_PROTOC_LIB}
    -DPROTOC_LIB:STRING=${_BRPC_PROTOC_LIB}
    -DProtobuf_PROTOC_EXECUTABLE:FILEPATH=${_BRPC_PROTOC_EXECUTABLE}
    -DProtobuf_INCLUDE_DIR:PATH=${Protobuf_INCLUDE_DIR}
    -DProtobuf_LIBRARY:FILEPATH=${_BRPC_PROTOBUF_LIB}
    -DProtobuf_LIBRARY_RELEASE:FILEPATH=${_BRPC_PROTOBUF_LIB}
    -DProtobuf_PROTOC_LIBRARY:FILEPATH=${_BRPC_PROTOC_LIB}
    # brpc's pthread mutex hook resolves the real pthread symbols with RTLD_NEXT.
    # datasystem_worker can load libpthread before libbrpc, which makes that
    # lookup skip the real implementation and fail during process startup.
    "-DCMAKE_CPP_FLAGS:STRING=-I${absl_INCLUDE_DIR} -I${ZLIB_INCLUDE_DIRS} -DNO_PTHREAD_MUTEX_HOOK")

if (KVTEST_BUILD_STATIC)
    list(APPEND brpc_CMAKE_OPTIONS
        -DBUILD_SHARED_LIBS:BOOL=OFF
        -DWITH_BRPC_SHARED_LIB:BOOL=OFF)
    # Pass --whole-archive for all protobuf .a files via CMAKE_EXE_LINKER_FLAGS.
    # cmake's target_link_libraries strips -Wl,--end-group (doesn't recognize
    # it as a library), so --start-group can't be used via PROTOC_LIB.
    # CMAKE_EXE_LINKER_FLAGS is raw linker flags — not filtered by cmake.
    # --whole-archive forces ALL .o files from the archives to be included,
    # eliminating circular dep link order issues.
    list(APPEND brpc_CMAKE_OPTIONS
        "-DCMAKE_EXE_LINKER_FLAGS:STRING=${_KVTEST_STATIC_LDFLAGS}")
endif()

# brpc's CMakeLists.txt unconditionally overwrites CMAKE_CXX_FLAGS (line 149), so passing -I for
# absl via CMAKE_CXX_FLAGS would be discarded. Instead, pass it via CMAKE_CPP_FLAGS which brpc
# accumulates into its final CMAKE_CXX_FLAGS (lines 136-175). absl and zlib are needed because
# protobuf 4.25.5 headers transitively include absl/strings/string_view.h and zlib.h.
set(brpc_CXX_FLAGS ${THIRDPARTY_SAFE_FLAGS})
set(brpc_C_FLAGS ${THIRDPARTY_SAFE_FLAGS})

set(brpc_PATCHES
    ${CMAKE_SOURCE_DIR}/third_party/patches/brpc/fix-boringssl-compat.patch
    ${CMAKE_SOURCE_DIR}/third_party/patches/brpc/fix-rwlock-timeout.patch
    ${CMAKE_SOURCE_DIR}/third_party/patches/brpc/avoid-glog-flag-conflicts.patch
    ${CMAKE_SOURCE_DIR}/third_party/patches/brpc/link-pthread-runtime.patch
    ${CMAKE_SOURCE_DIR}/third_party/patches/brpc/link-configured-zlib.patch)

if (DS_BUILD_STATIC_SDK)
    list(APPEND brpc_PATCHES
        "${CMAKE_SOURCE_DIR}/third_party/patches/brpc/static-sdk-protobuf-targets.patch"
        "${CMAKE_SOURCE_DIR}/third_party/patches/brpc/static-sdk-lazy-concurrency-default.patch")
    get_filename_component(_BRPC_PROTOBUF_PACKAGE_PARENT "${_BRPC_PROTOBUF_CMAKE_DIR}" DIRECTORY)
    list(APPEND brpc_CMAKE_OPTIONS
        "-Dutf8_range_DIR:PATH=${_BRPC_PROTOBUF_PACKAGE_PARENT}/utf8_range"
        "-DCMAKE_CPP_FLAGS:STRING=${THIRDPARTY_SAFE_FLAGS} -I${absl_INCLUDE_DIR} -I${ZLIB_INCLUDE_DIRS} -DNO_PTHREAD_MUTEX_HOOK")
endif()

# brpc's build runs the project's protoc which dlopen-s libprotoc.so.<ver> at runtime.
# Without LD_LIBRARY_PATH the protoc invocation fails with "cannot open shared object file".
# Prepend the project's protobuf lib dir for the duration of this add_thirdparty_lib.
if (EXISTS ${Protobuf_ROOT}/lib64)
    set(_BRPC_PROTOC_LIB_DIR ${Protobuf_ROOT}/lib64)
else()
    set(_BRPC_PROTOC_LIB_DIR ${Protobuf_ROOT}/lib)
endif()
set(_BRPC_SAVED_LD_LIBRARY_PATH "$ENV{LD_LIBRARY_PATH}")
set(ENV{LD_LIBRARY_PATH} "${_BRPC_PROTOC_LIB_DIR}:$ENV{LD_LIBRARY_PATH}")

add_thirdparty_lib(brpc
    URL ${brpc_URL}
    SHA256 ${brpc_SHA256}
    FAKE_SHA256 ${brpc_FAKE_SHA256}
    VERSION ${brpc_VERSION}
    CONF_OPTIONS ${brpc_CMAKE_OPTIONS}
    CXX_FLAGS ${brpc_CXX_FLAGS}
    C_FLAGS ${brpc_C_FLAGS}
    PATCHES ${brpc_PATCHES}
    EXTRA_MSGS ${brpc_EXTRA_MSGS})

# Restore the previous LD_LIBRARY_PATH so we don't leak the protobuf lib path into later steps.
set(ENV{LD_LIBRARY_PATH} "${_BRPC_SAVED_LD_LIBRARY_PATH}")

# Expose brpc's include and lib paths for downstream CMakeLists.txt.
# brpc's cmake build packs bthread/butil/bvar into libbrpc.{a,so}; they are not
# separately installed, so a single link to libbrpc exposes all symbols.
set(BRPC_INCLUDE_DIR ${brpc_ROOT}/include)
set(BRPC_LIB_DIR ${brpc_ROOT}/lib)
if (EXISTS ${brpc_ROOT}/lib64)
    set(BRPC_LIB_DIR ${brpc_ROOT}/lib64)
endif()
# A patch can change both brpc_ROOT and the bthread ABI. Resolve the library alongside the current headers.
unset(BRPC_LIBRARY CACHE)
find_library(BRPC_LIBRARY
    NAMES brpc
    PATHS ${BRPC_LIB_DIR}
    REQUIRED
    NO_DEFAULT_PATH)
include_directories(SYSTEM ${BRPC_INCLUDE_DIR})

# Convenience aggregate for targets that need brpc (incl. bthread/butil/bvar) + their deps.
# protobuf::libprotobuf is needed because libbrpc.so links against it at build time
# but find_library above returns a raw .so path without its NEEDED transitive deps.
# Adding it explicitly ensures consumers get -L<protobuf_lib_dir> -lprotobuf.
# protobuf::libprotobuf also transitively brings in absl (protobuf was built with
# -Dprotobuf_ABSL_PROVIDER=package), resolving libbrpc.so's absl symbols.
set(BRPC_LIBRARIES
    ${BRPC_LIBRARY}
    ${gflags_LIBRARY}
    ${leveldb_LIBRARY}
    protobuf::libprotobuf
    Threads::Threads)

if (DS_BUILD_STATIC_SDK)
    list(APPEND BRPC_LIBRARIES OpenSSL::SSL OpenSSL::Crypto ZLIB::ZLIB ${CMAKE_DL_LIBS})
endif()

if (DEFINED EXPORT_TO_USER_ENV_FILE)
    file(APPEND "${EXPORT_TO_USER_ENV_FILE}"
        "set(BRPC_INCLUDE_DIR ${BRPC_INCLUDE_DIR})" "\n"
        "set(BRPC_LIB_DIR ${BRPC_LIB_DIR})" "\n")
endif()
