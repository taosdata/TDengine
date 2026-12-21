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

INCLUDE_DIRECTORIES(${TD_SOURCE_DIR}/src/util/inc)

if(TD_LINUX)
    add_executable(osAtomicTests "osAtomicTests.cpp")
    DEP_ext_gtest(osAtomicTests)
    target_link_libraries(osAtomicTests PRIVATE os util)
    add_test(
        NAME osAtomicTests
        COMMAND osAtomicTests
    )

    add_executable(osDirTests "osDirTests.cpp")
    DEP_ext_gtest(osDirTests)
    target_link_libraries(osDirTests PRIVATE os util)
    add_test(
        NAME osDirTests
        COMMAND osDirTests
    )

    add_executable(osFileTests "osFileTests.cpp")
    DEP_ext_gtest(osFileTests)
    target_link_libraries(osFileTests PRIVATE os util)
    add_test(
        NAME osFileTests
        COMMAND osFileTests
    )

    add_executable(osEnvTests "osEnvTests.cpp")
    DEP_ext_gtest(osEnvTests)
    target_link_libraries(osEnvTests PRIVATE os util)
    add_test(
        NAME osEnvTests
        COMMAND osEnvTests
    )

    add_executable(osTests "osTests.cpp")
    DEP_ext_gtest(osTests)
    target_link_libraries(osTests PRIVATE os util)
    add_test(
        NAME osTests
        COMMAND osTests
    )

endif()

if(TD_LINUX OR TD_DARWIN)
    add_executable(osThreadTests "osThreadTests.cpp")
    DEP_ext_gtest(osThreadTests)
    target_link_libraries(osThreadTests PRIVATE os util)
    if(TD_DARWIN)
        # Skip 3 pre-existing platform-difference cases on macOS (not rwlock tests).
        add_test(
            NAME osThreadTests
            COMMAND osThreadTests --gtest_filter=-osThreadTests.attr:osThreadTests.cond:osThreadTests.spinlock
        )
    else()
        add_test(
            NAME osThreadTests
            COMMAND osThreadTests
        )
    endif()
endif()

add_executable(osMathTests "osMathTests.cpp")
DEP_ext_gtest(osMathTests)
target_link_libraries(osMathTests PRIVATE os util)
add_test(
    NAME osMathTests
    COMMAND osMathTests
)

add_executable(osSemaphoreTests "osSemaphoreTests.cpp")
DEP_ext_gtest(osSemaphoreTests)
target_link_libraries(osSemaphoreTests PRIVATE os util)
add_test(
    NAME osSemaphoreTests
    COMMAND osSemaphoreTests
)

add_executable(osSleepTests "osSleepTests.cpp")
DEP_ext_gtest(osSleepTests)
target_link_libraries(osSleepTests PRIVATE os util)
add_test(
    NAME osSleepTests
    COMMAND osSleepTests
)

if(NOT TD_WINDOWS)
add_executable(osStringTests "osStringTests.cpp")
DEP_ext_gtest(osStringTests )
target_link_libraries(osStringTests PRIVATE os util)
add_test(
    NAME osStringTests
    COMMAND osStringTests
)
endif()

add_executable(osSystemTests "osSystemTests.cpp")
DEP_ext_gtest(osSystemTests)
target_link_libraries(osSystemTests PRIVATE os util)
add_test(
    NAME osSystemTests
    COMMAND osSystemTests
)

add_executable(osTimeTests "osTimeTests.cpp")
DEP_ext_gtest(osTimeTests)
target_link_libraries(osTimeTests PRIVATE os util)
add_test(
    NAME osTimeTests
    COMMAND osTimeTests
)

add_executable(osLocaleTests "osLocaleTests.cpp")
DEP_ext_gtest(osLocaleTests)
target_link_libraries(osLocaleTests PRIVATE os util)
add_test(
    NAME osLocaleTests
    COMMAND osLocaleTests
)

add_executable(osPrivateFileTest "osPrivateFileTest.cpp")
DEP_ext_gtest(osPrivateFileTest)
target_link_libraries(osPrivateFileTest PRIVATE os util)
add_test(NAME osPrivateFileTest COMMAND osPrivateFileTest)
