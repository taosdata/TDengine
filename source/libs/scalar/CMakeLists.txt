# Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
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

aux_source_directory(src SCALAR_SRC)

add_library(scalar STATIC ${SCALAR_SRC}
    src/sclmysqlformat.c)
target_include_directories(
    scalar
    PUBLIC "${TD_SOURCE_DIR}/include/libs/scalar"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/inc"
    PRIVATE "${TD_SOURCE_DIR}/source/libs/totp/inc"
)

target_link_libraries(scalar
    PRIVATE os
    PRIVATE util
    PRIVATE common
    PRIVATE nodes
    PRIVATE function
    PRIVATE qcom
    PRIVATE parser
    PRIVATE geometry
    PRIVATE decimal
    PRIVATE totp
)

if(UNIX AND NOT APPLE)
    # scalar and parser reference each other when statically linked by tests.
    # Ask CMake to rescan the link interface enough times for GNU ld.
    set_property(TARGET scalar PROPERTY LINK_INTERFACE_MULTIPLICITY 3)
endif()

if(BUILD_TEST)
    ADD_SUBDIRECTORY(test)
endif()
