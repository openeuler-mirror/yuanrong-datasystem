cmake_minimum_required(VERSION 3.14.1)

# When downloading and extracting files from a URL, the timestamp is handled by using the current system time as the timestamp for the extracted files.
if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
endif()

# Enable _ROOT variable support (e.g., ZLIB_ROOT, etc.)
if(POLICY CMP0074)
    cmake_policy(SET CMP0074 NEW)
endif()

project(Datasystem DESCRIPTION "DataSystem for Distributed Data Cache" LANGUAGES CXX C)

# Version specified
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/VERSION")
file(STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/VERSION" DATASYSTEM_VERSION)
add_compile_definitions(DATASYSTEM_VERSION="${DATASYSTEM_VERSION}")
message(STATUS "Datasystem version is ${DATASYSTEM_VERSION}")

include(CMakePackageConfigHelpers)
include(CheckCXXCompilerFlag)

# Options for build.
include(cmake/options.cmake)
if (DS_BUILD_STATIC_SDK)
    include(cmake/static-sdk/client.cmake)
    return()
endif()
include(cmake/util.cmake)

if (BUILD_STREAM_CACHE)
    set(STREAM_CACHE_ENABLED True)
    set(STREAM_CACHE_ENABLED_CMAKE ON)
else()
    set(STREAM_CACHE_ENABLED False)
    set(STREAM_CACHE_ENABLED_CMAKE OFF)
endif()
set(DATASYSTEM_PYTHON_GENERATED_DIR "${CMAKE_BINARY_DIR}/generated/yr/datasystem")
file(MAKE_DIRECTORY "${DATASYSTEM_PYTHON_GENERATED_DIR}")
file(GLOB_RECURSE DATASYSTEM_PYTHON_SOURCES CONFIGURE_DEPENDS
        RELATIVE "${CMAKE_SOURCE_DIR}/python/yr/datasystem"
        "${CMAKE_SOURCE_DIR}/python/yr/datasystem/*.py")
foreach(PYTHON_SOURCE IN LISTS DATASYSTEM_PYTHON_SOURCES)
    if (NOT BUILD_STREAM_CACHE AND PYTHON_SOURCE STREQUAL "stream_client.py")
        file(REMOVE "${DATASYSTEM_PYTHON_GENERATED_DIR}/${PYTHON_SOURCE}")
        continue()
    endif()
    configure_file(
            "${CMAKE_SOURCE_DIR}/python/yr/datasystem/${PYTHON_SOURCE}"
            "${DATASYSTEM_PYTHON_GENERATED_DIR}/${PYTHON_SOURCE}"
            COPYONLY)
endforeach()
configure_file(
    "${CMAKE_SOURCE_DIR}/cmake/python_build_features.py.in"
    "${DATASYSTEM_PYTHON_GENERATED_DIR}/_build_features.py"
    @ONLY)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Use C++17 standard.
set(CMAKE_CXX_STANDARD 17)

# compiler flags that are common across debug/release builds:
if (USE_SANITIZER)
    # use Google sanitizers to detect memory leak and thread race.
    string(TOUPPER ${USE_SANITIZER} USE_SANITIZER)
    if (${USE_SANITIZER} STREQUAL "ADDRESS")
        set(SANITIZER_FLAGS "-fsanitize=address -fno-omit-frame-pointer -g3")
    elseif (${USE_SANITIZER} STREQUAL "THREAD")
        set(SANITIZER_FLAGS "-fsanitize=thread -g3")
    elseif (${USE_SANITIZER} STREQUAL "UNDEFINED")
        set(SANITIZER_FLAGS "-fsanitize=undefined -fno-sanitize=alignment -fsanitize=float-cast-overflow -fno-sanitize-recover=all -O0")
        # GCC 14 UBSAN injects non-constant instrumentation around function-pointer
        # comparisons, which breaks constexpr evaluation in
        # absl::container_internal::raw_hash_set (hash_policy_traits.h:
        # `get_hash_slot_fn<Hash>() == nullptr` -> "is not a constant expression").
        # The fix is `-fno-sanitize=function`, but only GCC versions that recognize
        # the `function` sub-check name accept this flag; older / stripped-down GCC
        # builds reject it with `unrecognized argument to '-fno-sanitize=' option:
        # 'function'`. Detect support and add it conditionally. The Bazel path
        # (`.bazelrc build:ubsan`) instead disables UBSAN on all external repos via
        # `--per_file_copt=external/.*@-fno-sanitize=undefined`, which is more
        # robust because it is compiler-version-independent.
        check_cxx_compiler_flag("-fno-sanitize=function" CXX_COMPILER_SUPPORTS_FNO_SANITIZE_FUNCTION)
        if (CXX_COMPILER_SUPPORTS_FNO_SANITIZE_FUNCTION)
            set(SANITIZER_FLAGS "${SANITIZER_FLAGS} -fno-sanitize=function")
        endif ()
    elseif (${USE_SANITIZER} STREQUAL "ADDRESS_UNDEFINED")
        # Combined AddressSanitizer + UndefinedBehaviorSanitizer. ASAN and UBSAN
        # share the same compiler runtime (libasan pulls in libubsan), so the
        # GCC/Clang vendors explicitly support `-fsanitize=address,undefined` as
        # a single composition. TSan is mutually exclusive with both runtimes
        # and cannot be combined here. The combined mode is useful for CI gates
        # that want memory-safety and UB coverage in a single build. See the
        # standalone UNDEFINED branch above for the GCC 14 + absl raw_hash_set
        # workaround justification; the same conditional `-fno-sanitize=function`
        # is applied here because UBSAN instrumentation is active. A distinct
        # cache variable name is used (rather than reusing
        # CXX_COMPILER_SUPPORTS_FNO_SANITIZE_FUNCTION from the UNDEFINED branch)
        # so the two branches remain independent and future restructuring that
        # runs both in the same configure step stays unambiguous.
        set(SANITIZER_FLAGS "-fsanitize=address,undefined -fno-omit-frame-pointer -g3 -fno-sanitize=alignment -fsanitize=float-cast-overflow -fno-sanitize-recover=all -O0")
        check_cxx_compiler_flag("-fno-sanitize=function" CXX_COMPILER_SUPPORTS_FNO_SANITIZE_FUNCTION_ADDR_UNDEF)
        if (CXX_COMPILER_SUPPORTS_FNO_SANITIZE_FUNCTION_ADDR_UNDEF)
            set(SANITIZER_FLAGS "${SANITIZER_FLAGS} -fno-sanitize=function")
        endif ()
    else ()
        message(FATAL_ERROR "Unrecognized google sanitizers mode: ${USE_SANITIZER}")
    endif ()
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${SANITIZER_FLAGS}")
endif ()
# -Wall: Enable all warnings.
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall")
# -g3: Enable symbols for profiler tools.
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -g3")
# -Werror: Treat compile warnings as errors.
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Werror")
# -fsigned-char: Certain platforms such as ARM do not use signed chars by default.
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsigned-char")
# -Wextra: Enables some extra warning.
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wextra")
# -Wfloat-equal: Warn if floating-point values are used in equality comparisons
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wfloat-equal")
# -fno-common: Specifies that the compiler places uninitialized global variables in the BSS section of the object file.
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fno-common")
# -rdynamic: Pass the flag -export-dynamic to the ELF linker, on targets that support it.
# This option is needed to allow obtaining backtraces from within a program.
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -rdynamic")

# -fPIC: Position Independent Code(PIC), is only necessary when producing shared objects.
add_definitions(-fPIC)

# debug build flags:
# -ggdb: Enable gdb debugging.
set(CMAKE_CXX_FLAGS_DEBUG "-ggdb")
# -O0: No optimize.
set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -O0")
# -ftrapv: Generates traps for signed overflow on addition, subtraction, multiplication operations.
set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -ftrapv")
# -fstack-check: Add stack check.
set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -fstack-check")
# -DDEBUG: Add DEBUG Marco.
set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -DDEBUG")

# release build flags:
# -O2: Turns on all optimization flags.
set(CMAKE_CXX_FLAGS_RELEASE "-O2")
# -fstack-protector-strong: Stack protect.
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -fstack-protector-strong")
# -Wl,-z,relro: Read-Only Relocations (RELRO).
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -Wl,-z,relro")
# -Wl,-z,now: Bind now.
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -Wl,-z,now")
# -Wl,-z,noexecstack: Non-Executable Memory.
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -Wl,-z,noexecstack")
# -D_FORTIFY_SOURCE=2: Add checks at compile-time and run-time.
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -D_FORTIFY_SOURCE=2")
# -fPIE -pie: Support address space layout randomization (ASLR).
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -fPIE -pie")
# -DNDEBUG: Turn off dchecks/asserts/debug only code.
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -DNDEBUG")
# -Wl,--build-id=none: for build consistency.
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -Wl,--build-id=none")

# Override -g3 (common flags) with -g1 for release builds to reduce compiler memory.
# -g3 emits full macro debug info which increases cc1plus RSS by 20-30%.
# -g1 still preserves function names and line numbers needed for backtraces.
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -g1")

set_property(GLOBAL PROPERTY RULE_LAUNCH_COMPILE "${CMAKE_COMMAND} -E time")
set_property(GLOBAL PROPERTY RULE_LAUNCH_LINK "${CMAKE_COMMAND} -E time")

find_program(CCACHE "ccache")
if (CCACHE)
    message(STATUS "Use ccache to accelerate compilation")
    set(CMAKE_C_COMPILER_LAUNCHER ${CCACHE})
    set(CMAKE_CXX_COMPILER_LAUNCHER ${CCACHE})
endif ()

if (BUILD_COVERAGE)
    message(STATUS "Build code with coverage mode.")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fprofile-arcs -ftest-coverage")
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fprofile-arcs -ftest-coverage")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fprofile-arcs -ftest-coverage -lgcov")
    add_compile_definitions(BUILD_COVERAGE)
endif ()

if (ENABLE_PERF)
    add_compile_definitions(ENABLE_PERF)
    message(STATUS "Enable perf point log")
endif ()

if (BUILD_HETERO)
    add_compile_definitions(BUILD_HETERO)
    message(STATUS "Enable hetero")
    if (BUILD_HETERO_NPU)
        add_compile_definitions(USE_NPU)
        message(STATUS "  - NPU (Ascend) backend enabled")
    endif()
    if (BUILD_HETERO_GPU)
        add_compile_definitions(USE_GPU)
        message(STATUS "  - GPU (CUDA) backend enabled")
    endif()
endif ()

if (BUILD_PIPLN_H2D)
    add_compile_definitions(BUILD_PIPLN_H2D)
    message(STATUS "Enable pipeline h2d")
endif ()

set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_CURRENT_SOURCE_DIR}/cmake/module")

set(GIT_HASH "Unknown")
set(GIT_BRANCH "Unknown")
get_git_hash(GIT_HASH)
get_git_branch(GIT_BRANCH)
message(STATUS "GIT COMMIT: ${GIT_HASH}; BRANCH: ${GIT_BRANCH}")

if (BUILD_WITH_URMA AND NOT CMAKE_SYSTEM_PROCESSOR STREQUAL "aarch64")
    message(FATAL_ERROR "cpu:ub requires aarch64")
endif()
# Import the third party we depends.
include(cmake/dependency.cmake)

include_directories(include)
include_directories(src)
if (BUILD_TRANSFER_ENGINE AND BUILD_HETERO AND BUILD_HETERO_NPU)
    set(TRANSFER_ENGINE_BUILD_PYTHON ${BUILD_PYTHON_API} CACHE BOOL "" FORCE)
    set(TRANSFER_ENGINE_BUILD_TESTS ${WITH_TESTS} CACHE BOOL "" FORCE)
    set(TRANSFER_ENGINE_PYTHON_OUTPUT_DIR "${DATASYSTEM_PYTHON_GENERATED_DIR}" CACHE PATH "Integrated Python package" FORCE)
    add_subdirectory(transfer_engine)
endif()

# include proto pb files
include_directories(${CMAKE_BINARY_DIR}/src)

if (WITH_TESTS)
    add_compile_definitions(WITH_TESTS)
endif ()

add_subdirectory(src/datasystem)
if (BUILD_HETERO AND BUILD_HETERO_NPU AND NOT TARGET ds_hixl_plugin)
    message(FATAL_ERROR "NPU requires CANN and HIXL >= 8.5.2 for RoCE and HCCS")
endif()
add_subdirectory(dsbench)

if (WITH_TESTS)
    enable_testing()
    if (BUILD_WITH_URMA_MOCK)
        add_subdirectory(tests/support)
    endif()
    add_subdirectory(tests)
endif ()

if (BUILD_JAVA_API)
    add_subdirectory(java)
endif ()

include(cmake/package.cmake)

file(GLOB_RECURSE PROJECT_SOURCES "src/*.cpp" "include/*.h" "src/*.h")
foreach(SOURCE_FILE ${PROJECT_SOURCES})
    file(READ ${SOURCE_FILE} FILE_CONTENTS)
    string(FIND "${FILE_CONTENTS}" "#include <regex>" FOUND_REGEX)
    if (NOT ${FOUND_REGEX} EQUAL -1)
        message(FATAL_ERROR "${SOURCE_FILE} include <regex>, std::regex is not avaliale, use re2 to replace")
    endif()
endforeach()
