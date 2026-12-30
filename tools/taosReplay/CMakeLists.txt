# taosreplay -- development tool, deliberately NOT installed (FS 4.10, DS 10.1).
# There is no install() rule here on purpose: the tool reads recordings that contain
# unmasked SQL, and shipping it in the product package would invite running it
# against production.
# replayShift.c rewrites replayed write timestamps for --repeat runs (DS 6.23).
aux_source_directory(src REPLAY_SRC)

add_executable(taosreplay ${REPLAY_SRC})

target_include_directories(taosreplay
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/inc"
    PRIVATE "${TD_SOURCE_DIR}/include/client"
    PRIVATE "${TD_SOURCE_DIR}/source/libs/wlr/inc"
)

# Public taos.h only, plus the shared format library. No client internals: that is
# what keeps the recording format the actual contract between the two (DS 7.2).
#
# Link the client library alone. Adding libtaosnative, os, or util here gives this
# executable its own copies of the process-global client state (tsNumOfCores,
# tsLocale, tsTimezoneStr, tsCfg, ...). Those globals are validated during the client's
# config pre-load, so a second copy that never ran osDefaultInit leaves numOfCores=0 and
# every taos_connect fails with "Out of range". libtaos.so already exports the os/util
# helpers this tool uses.
target_link_libraries(taosreplay
    PRIVATE ${TAOS_LIB}
    PRIVATE wlr
)

if(BUILD_TEST)
    add_executable(replayLaneTest test/replayLaneTest.cpp src/replayLane.c src/replayInput.c)
    DEP_ext_gtest(replayLaneTest)
    target_include_directories(replayLaneTest PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/inc"
        "${TD_SOURCE_DIR}/include/client"
        "${TD_SOURCE_DIR}/source/libs/wlr/inc"
    )
    target_link_libraries(replayLaneTest PRIVATE ${TAOS_LIB} ${TAOS_NATIVE_LIB} wlr os util)
    add_test(NAME replay_lane_test COMMAND replayLaneTest)
    set_tests_properties(replay_lane_test PROPERTIES TIMEOUT 30)

    add_executable(replayShiftTest test/replayShiftTest.cpp src/replayShift.c)
    DEP_ext_gtest(replayShiftTest)
    target_include_directories(replayShiftTest PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/inc"
        "${TD_SOURCE_DIR}/include/client"
        "${TD_SOURCE_DIR}/source/libs/wlr/inc"
    )
    target_link_libraries(replayShiftTest PRIVATE ${TAOS_LIB} ${TAOS_NATIVE_LIB} wlr os util)
    add_test(NAME replay_shift_test COMMAND replayShiftTest)
    set_tests_properties(replay_shift_test PROPERTIES TIMEOUT 30)

    add_executable(replayDedupTest test/replayDedupTest.cpp src/replayDedup.c)
    DEP_ext_gtest(replayDedupTest)
    target_include_directories(replayDedupTest PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/inc"
        "${TD_SOURCE_DIR}/include/client"
        "${TD_SOURCE_DIR}/source/libs/wlr/inc"
    )
    target_link_libraries(replayDedupTest PRIVATE ${TAOS_LIB} ${TAOS_NATIVE_LIB} wlr os util)
    add_test(NAME replay_dedup_test COMMAND replayDedupTest)
    set_tests_properties(replay_dedup_test PROPERTIES TIMEOUT 30)
endif()
