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

aux_source_directory(src QNODE_SRC)
add_library(qnode STATIC ${QNODE_SRC})
target_include_directories(
    qnode
    PUBLIC "${TD_SOURCE_DIR}/include/dnode/qnode"
    private "${CMAKE_CURRENT_SOURCE_DIR}/inc"
)
target_link_libraries(
    qnode
    PRIVATE transport
    PRIVATE os
    PRIVATE common
    PRIVATE util
    PRIVATE qworker
    PRIVATE qcom
    PRIVATE executor
    PRIVATE tdb
    PRIVATE wal
    PRIVATE index
)

if(BUILD_TEST)
  add_executable(qnodeTest test/qnodeTests.cpp)
  DEP_ext_gtest(qnodeTest)
  DEP_ext_cppstub(qnodeTest)
  target_link_libraries(qnodeTest PRIVATE qnode qworker executor qcom planner nodes parser index)
  target_include_directories(qnodeTest PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}/inc"
    "${TD_SOURCE_DIR}/include"
    "${TD_SOURCE_DIR}/include/os"
    "${TD_SOURCE_DIR}/include/util"
    "${TD_SOURCE_DIR}/include/common"
    "${TD_SOURCE_DIR}/include/libs/executor"
    "${TD_SOURCE_DIR}/include/libs/qcom"
    "${TD_SOURCE_DIR}/include/libs/planner"
    "${TD_SOURCE_DIR}/include/libs/nodes"
    "${TD_SOURCE_DIR}/include/libs/parser"
    "${TD_SOURCE_DIR}/include/libs/function"
    "${TD_SOURCE_DIR}/include/libs/scalar"
    "${TD_SOURCE_DIR}/include/libs/wal"
    "${TD_SOURCE_DIR}/include/libs/transport"
    "${TD_SOURCE_DIR}/source/libs/qworker/inc"
    "${TD_SOURCE_DIR}/source/util/inc"
  )
  target_compile_definitions(qnodeTest PRIVATE BUILD_TEST)
  add_test(NAME qnodeTest COMMAND qnodeTest)
endif()
