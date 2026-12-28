# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

MESSAGE(STATUS "build qcost unit test")

IF(NOT TD_DARWIN)
    AUX_SOURCE_DIRECTORY(${CMAKE_CURRENT_SOURCE_DIR} SOURCE_LIST)

    ADD_EXECUTABLE(qcostTest ${SOURCE_LIST})
    DEP_ext_gtest(qcostTest)
    TARGET_LINK_LIBRARIES(qcostTest PUBLIC os util qcost)

    TARGET_INCLUDE_DIRECTORIES(
        qcostTest
        PUBLIC "${TD_SOURCE_DIR}/include/libs/qcost"
        PRIVATE "${TD_SOURCE_DIR}/source/libs/qcost/inc"
        PRIVATE "${TD_SOURCE_DIR}/include/libs/nodes"
    )

    add_test(NAME qcostTest COMMAND qcostTest)
ENDIF()
