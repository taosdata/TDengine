# lastcache_bench -- development tool, deliberately NOT installed.
#
# It exists to measure the write-side cost of the last cache and the read-side
# QPS of last/last_row on raw data. It is not part of taosd and must not ship in
# the product package.
#
# Enable with -DBUILD_LASTCACHE_BENCH=ON.

add_executable(lastcache_bench lastcache_bench.c)

target_include_directories(lastcache_bench
    PRIVATE "${TD_SOURCE_DIR}/include/client"
)

target_link_libraries(lastcache_bench PRIVATE ${TAOS_LIB})

if(TD_LINUX)
    target_link_libraries(lastcache_bench PRIVATE pthread)
endif()
