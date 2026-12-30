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

aux_source_directory(. MNODE_STB_TEST_SRC)
add_executable(stbTest ${MNODE_STB_TEST_SRC})
target_link_libraries(
    stbTest
    PUBLIC sut
)

if(NOT TD_WINDOWS)
    add_test(
        NAME stbTest
        COMMAND stbTest
    )
endif(NOT TD_WINDOWS)

# the col id cases call mndAddSuperTableTag / mndAddSuperTableColumn directly and need the mnode private headers
target_include_directories(
    stbTest
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../../inc"
)
