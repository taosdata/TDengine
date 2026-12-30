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

MESSAGE(STATUS "build scheduler unit test")

IF(NOT TD_DARWIN)
        # GoogleTest requires at least C++11
        # The tests use designated initializers, which MSVC accepts only in
        # C++20 mode. /std:c++20 implies /permissive- and strict string
        # literals, so restore the permissive behavior these legacy test
        # fixtures were written for. Pass the options explicitly and in this
        # order: the last conformance setting wins, and CMake would otherwise
        # append its own /std flag after ours.
        IF(MSVC)
                ADD_COMPILE_OPTIONS($<$<COMPILE_LANGUAGE:CXX>:/std:c++20> $<$<COMPILE_LANGUAGE:CXX>:/permissive> $<$<COMPILE_LANGUAGE:CXX>:/Zc:strictStrings->)
        ELSE()
                SET(CMAKE_CXX_STANDARD 11)
        ENDIF()
        AUX_SOURCE_DIRECTORY(${CMAKE_CURRENT_SOURCE_DIR} SOURCE_LIST)

        ADD_EXECUTABLE(schedulerTest ${SOURCE_LIST})
        DEP_ext_gtest(schedulerTest)
        DEP_ext_cppstub(schedulerTest)

        IF(TD_GRANT)
                TARGET_LINK_LIBRARIES(
                        schedulerTest
                        PUBLIC os util common catalog transport qcom ${TAOS_NATIVE_LIB_STATIC} planner scheduler grant
                )
        ELSE()
                TARGET_LINK_LIBRARIES(
                        schedulerTest
                        PUBLIC os util common catalog transport qcom ${TAOS_NATIVE_LIB_STATIC} planner scheduler
                )
        ENDIF()

        TARGET_INCLUDE_DIRECTORIES(
                schedulerTest
                PUBLIC "${TD_SOURCE_DIR}/include/libs/scheduler/"
                PRIVATE "${TD_SOURCE_DIR}/source/libs/scheduler/inc"
        )
        add_test(
                NAME schedulerTest
                COMMAND schedulerTest
        )
ENDIF()
