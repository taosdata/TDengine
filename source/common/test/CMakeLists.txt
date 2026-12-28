# Copyright (c) 2021 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

MESSAGE(STATUS "build parser unit test")

add_executable(tmysqltimeTest "tmysqltimeTest.c" "../src/tmysqltime.c")
target_include_directories(
    tmysqltimeTest PRIVATE
    "${TD_SOURCE_DIR}/include/common"
    "${TD_SOURCE_DIR}/include/os"
)
add_test(NAME tmysqltimeTest COMMAND tmysqltimeTest)

# GoogleTest requires at least C++11
SET(CMAKE_CXX_STANDARD 11)

add_executable(cqDefinitionTest "cqDefinitionTest.cpp")
DEP_ext_gtest(cqDefinitionTest)
target_link_libraries(cqDefinitionTest PRIVATE common)
add_test(NAME cqDefinitionTest COMMAND cqDefinitionTest)

if(TD_LINUX)
    add_executable(commonTest "commonTests.cpp")
    DEP_ext_gtest(commonTest)
    target_link_libraries(commonTest PRIVATE os util common)
    DEP_ext_ssl(commonTest)
    target_include_directories(
        commonTest
        PUBLIC "${TD_SOURCE_DIR}/include/libs/common/"
        PRIVATE "${TD_SOURCE_DIR}/source/libs/common/inc"
    )
    add_test(
        NAME commonTest
        COMMAND commonTest
    )
endif()

# dataformatTest.cpp
add_executable(dataformatTest "dataformatTest.cpp")
DEP_ext_gtest(dataformatTest)
target_link_libraries(dataformatTest PRIVATE util common)
target_include_directories(
    dataformatTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
)
add_test(
    NAME dataformatTest
    COMMAND dataformatTest
)

add_executable(timezoneTest "timezoneTest.cpp")
DEP_ext_gtest(timezoneTest)
target_link_libraries(timezoneTest PRIVATE common)
target_include_directories(timezoneTest PRIVATE
    "${TD_SOURCE_DIR}/source/os/inc")
add_test(NAME timezoneTest COMMAND timezoneTest)

# tencryptCfgWriteTest.cpp
add_executable(tencryptCfgWriteTest "tencryptCfgWriteTest.cpp")
DEP_ext_gtest(tencryptCfgWriteTest)
target_link_libraries(tencryptCfgWriteTest PRIVATE os util common)
target_include_directories(
    tencryptCfgWriteTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
    PUBLIC "${TD_SOURCE_DIR}/include/os"
)
add_test(
    NAME tencryptCfgWriteTest
    COMMAND tencryptCfgWriteTest
)
if(TD_WINDOWS)
    foreach(_dll timezoneTestA timezoneTestB)
        add_library(${_dll} SHARED "timezoneTestDll.c")
        target_link_libraries(${_dll} PRIVATE common)
        add_dependencies(timezoneTest ${_dll})
    endforeach()
endif()

add_executable(cqTest "cqTest.cpp")
DEP_ext_gtest(cqTest)
target_link_libraries(cqTest PRIVATE common)
add_test(NAME cqTest COMMAND cqTest)

# ttimeNaturalUnitsTest.cpp
add_executable(ttimeNaturalUnitsTest "ttimeNaturalUnitsTest.cpp")
DEP_ext_gtest(ttimeNaturalUnitsTest)
target_link_libraries(ttimeNaturalUnitsTest PRIVATE common)
target_include_directories(
    ttimeNaturalUnitsTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
)
add_test(
    NAME ttimeNaturalUnitsTest
    COMMAND ttimeNaturalUnitsTest
)

# streamMsgTest.cpp
add_executable(streamMsgTest "streamMsgTest.cpp")
DEP_ext_gtest(streamMsgTest)
target_link_libraries(streamMsgTest PRIVATE os util common)
target_include_directories(
    streamMsgTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
)
add_test(
    NAME streamMsgTest
    COMMAND streamMsgTest
)

add_executable(subQueryMsgTest "subQueryMsgTest.cpp")
DEP_ext_gtest(subQueryMsgTest)
target_link_libraries(subQueryMsgTest PRIVATE os util common nodes planner parser catalog transport function qcom extconnector)
if(TD_GRANT)
    target_link_libraries(subQueryMsgTest PRIVATE grant)
endif()
add_test(NAME subQueryMsgTest COMMAND subQueryMsgTest)

# subStatusFormatTest.cpp
add_executable(subStatusFormatTest "subStatusFormatTest.cpp")
DEP_ext_gtest(subStatusFormatTest)
target_link_libraries(subStatusFormatTest PRIVATE os util common)
target_include_directories(
    subStatusFormatTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
)
add_test(NAME subStatusFormatTest COMMAND subStatusFormatTest)

# ttimeQuarterParseTest.cpp
add_executable(ttimeQuarterParseTest "ttimeQuarterParseTest.cpp")
DEP_ext_gtest(ttimeQuarterParseTest)
target_link_libraries(ttimeQuarterParseTest PRIVATE common)
target_include_directories(
    ttimeQuarterParseTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
)
add_test(
    NAME ttimeQuarterParseTest
    COMMAND ttimeQuarterParseTest
)

# machineCodeTest.cpp - format helpers behind the dnode heartbeat identity gate
add_executable(machineCodeTest "machineCodeTest.cpp")
DEP_ext_gtest(machineCodeTest)
target_link_libraries(machineCodeTest PRIVATE os util common)
target_include_directories(
    machineCodeTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/os"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
)
add_test(
    NAME machineCodeTest
    COMMAND machineCodeTest
)

# keySyncTest.cpp - taosk cluster key fingerprint, confirmed marker, backup and key sync protocol
add_executable(lastCacheMsgTest "lastCacheMsgTest.cpp")
DEP_ext_gtest(lastCacheMsgTest)
target_link_libraries(lastCacheMsgTest PRIVATE os util common)
target_include_directories(
    lastCacheMsgTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/os"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
)
add_test(NAME lastCacheMsgTest COMMAND lastCacheMsgTest)

add_executable(keySyncTest "keySyncTest.cpp")
DEP_ext_gtest(keySyncTest)
target_link_libraries(keySyncTest PRIVATE os util common)
target_include_directories(
    keySyncTest
    PUBLIC "${TD_SOURCE_DIR}/include/common"
    PUBLIC "${TD_SOURCE_DIR}/include/os"
    PUBLIC "${TD_SOURCE_DIR}/include/util"
)
add_test(
    NAME keySyncTest
    COMMAND keySyncTest
)

add_executable(streamWindowPlanTest "streamWindowPlanTest.cpp")
DEP_ext_gtest(streamWindowPlanTest)
DEP_ext_cppstub(streamWindowPlanTest)
target_link_libraries(streamWindowPlanTest PRIVATE os util common nodes)
add_test(NAME streamWindowPlanTest COMMAND streamWindowPlanTest)

# # cosCpTest.cpp
# add_executable(cosCpTest "cosCpTest.cpp")
# DEP_ext_gtest(cosCpTest)
# target_link_libraries(cosCpTest PRIVATE util common)
# target_include_directories(
    # cosCpTest
    # PUBLIC "${TD_SOURCE_DIR}/include/common"
    # PUBLIC "${TD_SOURCE_DIR}/include/util"
# )
# add_test(
    # NAME cosCpTest
    # COMMAND cosCpTest
# )

# if(${TD_LINUX})
    # # cosTest.cpp
    # add_executable(cosTest "cosTest.cpp")
    # DEP_ext_gtest(cosTest)
    # target_link_libraries(cosTest PRIVATE util common)
    # target_include_directories(
        # cosTest
        # PUBLIC "${TD_SOURCE_DIR}/include/common"
        # PUBLIC "${TD_SOURCE_DIR}/include/util"
    # )
    # add_test(
        # NAME cosTest
        # COMMAND cosTest
    # )
# endif()

if(TD_LINUX)
    # tmsg test
    add_executable(tmsgTest "")
    DEP_ext_gtest(tmsgTest)
    DEP_ext_cppstub(tmsgTest)
    target_sources(tmsgTest
        PRIVATE
        "tmsgTest.cpp"
        "../src/msg/tmsg.c"
        "../src/msg/streamMsg.c"
        "../src/msg/xnode.c"
    )
    target_include_directories(tmsgTest PUBLIC "${TD_SOURCE_DIR}/include/common/")
    target_link_libraries(tmsgTest PUBLIC os util common)
    add_test(
        NAME tmsgTest
        COMMAND tmsgTest
    )

    # config file for msg type table
    SET(MSG_TBL_FILE ${CMAKE_CURRENT_SOURCE_DIR}/msgTypeTable.ini)
    add_custom_command(TARGET tmsgTest POST_BUILD
        COMMAND ${CMAKE_COMMAND} -E copy_if_different ${MSG_TBL_FILE} $<TARGET_FILE_DIR:tmsgTest>
    )
endif()

# curlResolverFdTest.cpp: regression test for CVE-2025-0665 (libcurl 8.11.1 closes the resolver's eventfd twice).
# Linux only: it relies on eventfd and on the GNU ld --wrap option, which also reaches the static libcurl objects.
if(TD_LINUX)
    add_executable(curlResolverFdTest "curlResolverFdTest.cpp")
    DEP_ext_gtest(curlResolverFdTest)
    DEP_ext_curl(curlResolverFdTest)   # also links ext_ssl and ext_zlib
    target_link_libraries(curlResolverFdTest PRIVATE dl)
    target_link_options(curlResolverFdTest PRIVATE -Wl,--wrap=close -Wl,--wrap=getaddrinfo)
    add_test(
        NAME curlResolverFdTest
        COMMAND curlResolverFdTest
    )
endif()
