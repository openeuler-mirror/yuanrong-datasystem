if (URMA_INCLUDE_LOCATION)
    find_path(URMA_INCLUDE_DIR ub/umdk/urma/urma_api.h
        PATHS ${URMA_INCLUDE_LOCATION}
        NO_DEFAULT_PATH
        DOC "Path to the urma api header file (download mode)")
else()
    find_path(URMA_INCLUDE_DIR ub/umdk/urma/urma_api.h
        DOC "Path to the urma api header file")
endif()

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(URMA REQUIRED_VARS URMA_INCLUDE_DIR)
