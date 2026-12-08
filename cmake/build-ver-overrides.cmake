# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

# Migration of BUILD_VER_OSTYPE / BUILD_VER_CPUTYPE cache entries.
#
# These two names are at the same time the documented -D overrides and the
# variables platform.cmake stores what it detected in.  A build directory
# configured by an older tree still holds an entry nobody asked for, because
# version.cmake used to FORCE-write the detected value back into the cache under
# these names; taken for an override, such an entry pins a stale platform
# forever (a Windows build kept reporting "Linux").
#
# Such an entry is recognisable by the help string of the `set(... CACHE STRING
# "<help>" ...)` call that created it: `-D` replaces the help string of the
# entry it overwrites with "No help, variable specified on the command line.",
# with or without an explicit `:STRING` type, so a value the user passes never
# matches here -- not even when the directory still has a leftover.
#
# TD_MIGRATE_BUILD_VER_CACHE() therefore runs *before* platform.cmake.  Dropping
# an entry is only safe when the detection that follows runs in full, that is,
# when it recreates the normal variable *and* the arch flags.  Dropping it after
# the detection left BUILD_VER_CPUTYPE empty -- platform.cmake only sets the
# flags for a value it did not have to detect itself -- and version.cmake then
# fell back to "x64", which relabelled an arm64 build directory as x64.
#
# Monorepo builds are deliberately not migrated: there the entries belong to the
# outer project, whose CMakeLists registers both names with
# `set(... CACHE STRING "OS type override")` on every configure.  That call
# keeps the value of an existing entry but replaces its help string, so a `-D`
# override would no longer be distinguishable from a leftover.

function(TD_MIGRATE_BUILD_VER_CACHE)
  if(NOT TD_COMMUNITY_STANDALONE)
    # In the monorepo build these cache entries belong to the outer project.
    return()
  endif()

  foreach(_var BUILD_VER_OSTYPE BUILD_VER_CPUTYPE)
    if(DEFINED CACHE{${_var}})
      get_property(_help CACHE ${_var} PROPERTY HELPSTRING)
      if("${_help}" MATCHES "^(OS type override|CPU type override|Global TD target (OS|CPU) type)$")
        # Leftover of an older tree: drop it so that platform.cmake detects the
        # platform from scratch.  options.cmake still knows the value and
        # reports it when it would have changed the resulting label.
        set(_TD_VER_STALE_${_var} "$CACHE{${_var}}" PARENT_SCOPE)
        unset(${_var} CACHE)
      endif()
      unset(_help)
    endif()
  endforeach()
endfunction()
