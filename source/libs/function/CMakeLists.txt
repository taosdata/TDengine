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

aux_source_directory(src FUNCTION_SRC)
aux_source_directory(src/detail FUNCTION_SRC_DETAIL)
list(REMOVE_ITEM FUNCTION_SRC src/udfd.c)

if(COMPILER_SUPPORT_AVX2)
    MESSAGE(STATUS "AVX2 instructions is ACTIVATED")
    set_source_files_properties(src/detail/tminmaxavx.c PROPERTIES COMPILE_FLAGS -mavx2)
endif()

add_library(function STATIC ${FUNCTION_SRC} ${FUNCTION_SRC_DETAIL})

target_include_directories(
    function
    PUBLIC
    "${TD_SOURCE_DIR}/include/libs/function"
    "${TD_SOURCE_DIR}/include/util"
    "${TD_SOURCE_DIR}/include/common"
    "${TD_SOURCE_DIR}/include/client"
    "${TD_SOURCE_DIR}/include/libs/crypt"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/inc"
)

target_link_libraries(
    function
    PRIVATE os
    PRIVATE util
    PRIVATE common
    PRIVATE nodes
    PRIVATE qcom
    PRIVATE scalar
    PRIVATE geometry
    PRIVATE decimal
    PRIVATE wideInteger
    PRIVATE crypt
    PUBLIC transport
)

# SET(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/build/bin)

if(BUILD_WITH_UDF)
add_executable(taosudf src/udfd.c)

if(TD_DARWIN)
    target_compile_options(taosudf PRIVATE -Wno-error=deprecated-non-prototype)
endif()

target_include_directories(
    taosudf
    PUBLIC
    "${TD_SOURCE_DIR}/include/libs/function"
    "${TD_SOURCE_DIR}/include/util"
    "${TD_SOURCE_DIR}/include/common"
    "${TD_SOURCE_DIR}/include/libs/transport"
    "${TD_SOURCE_DIR}/include/client"
    "${TD_SOURCE_DIR}/include/dnode/mgmt"
    "${TD_SOURCE_DIR}/source/dnode/mgmt/node_util/inc"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/inc"
)

target_link_libraries(
    taosudf
    PRIVATE os util common nodes function dnode
)

if(TD_ENTERPRISE AND UNIX AND NOT APPLE)
    # libextconnector.a references nodesRemotePlanToSQL (in libnodes.a).
    # libextconnector.a appears twice in the transitive link command; the object file that
    # holds nodesRemotePlanToSQL is only extracted from the second occurrence (after libnodes.a
    # has already been scanned). Using --undefined forces the linker to extract
    # nodesRemotePlanToSQL.c.o from libnodes.a on first encounter, making the symbol available
    # for all subsequent libextconnector.a references.
    target_link_options(taosudf PRIVATE "LINKER:--undefined=nodesRemotePlanToSQL")
endif()

# Export convergence for taosudf: no static consumers; UDF plugins (dlopen) need
# only libc (verified). Hide all non-taos_* (see taosudf.ver). GNU ld only.
# NOTE: also lets --gc-sections drop dead code previously kept only because it
# was exported (this tree otherwise fails to link: gsasl_init).
if(TD_LINUX)
    target_link_options(taosudf PRIVATE
        "LINKER:--version-script=${CMAKE_CURRENT_SOURCE_DIR}/taosudf.ver")
endif()


if(NOT TD_WINDOWS)
    if(APPLE)
        # macOS uses @loader_path (not $ORIGIN) and one LC_RPATH entry per path.
        set_target_properties(taosudf PROPERTIES
            INSTALL_RPATH "@loader_path;@loader_path/../lib;@loader_path/../driver"
            BUILD_WITH_INSTALL_RPATH FALSE
            SKIP_BUILD_RPATH FALSE
        )
    else()
        set_target_properties(taosudf PROPERTIES
            INSTALL_RPATH "$ORIGIN:$ORIGIN/../lib:$ORIGIN/../driver"
            BUILD_WITH_INSTALL_RPATH FALSE
            SKIP_BUILD_RPATH FALSE
        )
    endif()
endif()

if(UNIX AND NOT APPLE)
    # ref: https://cmake.org/cmake/help/latest/release/3.4.html#deprecated-and-removed-features
    set_target_properties(taosudf PROPERTIES
        ENABLE_EXPORTS ON
    )
endif()

if(BUILD_TEST)
    add_subdirectory(test)
endif()

endif()
