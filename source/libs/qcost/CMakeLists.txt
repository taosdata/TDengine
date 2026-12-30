# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

aux_source_directory(src QCOST_SRC)
add_library(qcost STATIC ${QCOST_SRC})

target_include_directories(
    qcost
    PUBLIC "${TD_SOURCE_DIR}/include/libs/qcost"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/inc"
    PRIVATE "${TD_SOURCE_DIR}/include/libs/nodes"
)

target_link_libraries(qcost PRIVATE os util)

if(BUILD_TEST)
    add_subdirectory(test)
endif()
