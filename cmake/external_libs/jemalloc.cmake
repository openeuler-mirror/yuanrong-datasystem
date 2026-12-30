set(jemalloc_VERSION 5.3.0)
if (NOT "$ENV{DS_LOCAL_LIBS_DIR}" STREQUAL "")
  set(jemalloc_URL "$ENV{DS_LOCAL_LIBS_DIR}/opensource_third_party/5.3.0.zip")
else()
  set(jemalloc_URL "https://gitee.com/mirrors/jemalloc/repository/archive/5.3.0.zip")
endif()
set(jemalloc_SHA256 "fcd383b168b72904f777e500631996366a633d1c40714f1601b7e739eb054613")

set(jemalloc_LG_PAGE "$ENV{DS_JEMALLOC_LG_PAGE}")
set(jemalloc_PAGE_OPTION "")
if (NOT "${jemalloc_LG_PAGE}" STREQUAL "")
  message(STATUS "jemalloc custom page size=2^${jemalloc_LG_PAGE} bytes")
  set(jemalloc_PAGE_OPTION "--with-lg-page=${jemalloc_LG_PAGE}")
endif()

# find_library caches absolute paths even when the page size changes the dependency root.
if (NOT "${DS_JEMALLOC_CONFIGURED_LG_PAGE}" STREQUAL "${jemalloc_LG_PAGE}")
  unset(JEMALLOC_INCLUDE_DIR CACHE)
  unset(JEMALLOC_STATIC_LIBRARY CACHE)
  unset(JEMALLOC_PIC_LIBRARY CACHE)
  unset(JEMALLOC_SHARED_LIBRARY CACHE)
  set(DS_JEMALLOC_CONFIGURED_LG_PAGE "${jemalloc_LG_PAGE}" CACHE INTERNAL "Configured jemalloc page exponent")
endif()

set(jemalloc_CONF_OPTIONS
    --with-malloc-conf=narenas:1,background_thread:true,max_background_threads:100,oversize_threshold:107374182400,lg_extent_max_active_fit:63
    --disable-cache-oblivious
    --disable-zone-allocator
    --without-export
    --disable-shared
    --enable-static
    --disable-cxx
    --enable-stats
    --disable-initial-exec-tls
    --with-jemalloc-prefix=datasystem_
    ${jemalloc_PAGE_OPTION})

set(jemalloc_C_FLAGS ${THIRDPARTY_SAFE_FLAGS})
set(jemalloc_LINK_FLAGS "-Wl,-z,now")

set(jemalloc_AUTOGEN sh autogen.sh)

set(_ORG_LD_FLAGS $ENV{LDFLAGS})
set(ENV{LDFLAGS} "${THIRDPARTY_SAFE_FLAGS} ${_ORG_LD_FLAGS}")

add_thirdparty_lib(Jemalloc
  URL ${jemalloc_URL}
  SHA256 ${jemalloc_SHA256}
  FAKE_SHA256 ${jemalloc_FAKE_SHA256}
  VERSION ${jemalloc_VERSION}
  CONF_OPTIONS ${jemalloc_CONF_OPTIONS}
  C_FLAGS ${jemalloc_C_FLAGS}
  TOOLCHAIN configure
  PRE_CONFIGURE ${jemalloc_AUTOGEN})

if (DS_BUILD_STATIC_SDK)
    set(JEMALLOC_INCLUDE_DIR "${Jemalloc_ROOT}/include")
    set(JEMALLOC_PIC_LIBRARY "")
    foreach(_libdir lib lib64)
        if (EXISTS "${Jemalloc_ROOT}/${_libdir}/libjemalloc_pic.a")
            set(JEMALLOC_PIC_LIBRARY "${Jemalloc_ROOT}/${_libdir}/libjemalloc_pic.a")
            break()
        endif()
    endforeach()
    if (NOT JEMALLOC_PIC_LIBRARY OR NOT EXISTS "${JEMALLOC_INCLUDE_DIR}/jemalloc/jemalloc.h")
        message(FATAL_ERROR "Prefixed jemalloc PIC archive/headers missing under ${Jemalloc_ROOT}")
    endif()
    include_directories("${JEMALLOC_INCLUDE_DIR}")
    set(ENV{LDFLAGS} "${_ORG_LD_FLAGS}")
    return()
endif()

set(Jemalloc_DIR ${Jemalloc_ROOT})
find_package(Jemalloc ${jemalloc_VERSION} REQUIRED)
include_directories(${JEMALLOC_INCLUDE_DIR})

# build jemalloc shared library
set(JemallocShared_CONF_OPTIONS
    --enable-shared
    --disable-static
    --disable-cxx
    --enable-stats
    ${jemalloc_PAGE_OPTION})

if (SUPPORT_JEPROF)
    message(STATUS "Support jemalloc memory profiling.")
    add_compile_definitions(SUPPORT_JEPROF)
    list(APPEND JemallocShared_CONF_OPTIONS --enable-prof)
endif ()

add_thirdparty_lib(JemallocShared
  URL ${jemalloc_URL}
  SHA256 ${jemalloc_SHA256}
  FAKE_SHA256 ${jemalloc_FAKE_SHA256}
  VERSION ${jemalloc_VERSION}
  CONF_OPTIONS ${JemallocShared_CONF_OPTIONS}
  C_FLAGS ${jemalloc_C_FLAGS}
  LINK_FLAGS ${jemalloc_LINK_FLAGS}
  TOOLCHAIN configure
  PRE_CONFIGURE ${jemalloc_AUTOGEN})

set(ENV{LDFLAGS} ${_ORG_LD_FLAGS})

set(JemallocShared_DIR ${JemallocShared_ROOT})
find_package(JemallocShared ${jemalloc_VERSION} REQUIRED)
