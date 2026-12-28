# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

%define homepath         /usr/local/taos
%define userlocalpath    /usr/local
%define cfg_install_dir  /etc/taos
%define __strip /bin/true
%global __python /usr/bin/python3
%global _build_id_links none

Name:		%{product_name}
Version:	%{_version}
Provides:   tdengine = %{_version}
Obsoletes:  tdengine < 3.3.7.0
Release:	3%{?dist}
Summary:	tdengine from taosdata
Group:	  Application/Database
License:	AGPL
URL:		  www.taosdata.com
AutoReqProv: no

#BuildRoot:  %_topdir/BUILDROOT
BuildRoot:   %{_tmppath}/%{name}-%{version}-%{release}-root

#Prefix: /usr/local/taos

#BuildRequires:
#Requires:

%description
Big Data Platform Designed and Optimized for IoT

#"prep" Nothing needs to be done
#%prep
#%setup -q
#%setup -T

#"build" Nothing needs to be done
#%build
#%configure
#make %{?_smp_mflags}

%install
#make install DESTDIR=%{buildroot}
rm -rf %{buildroot}

echo topdir: %{_topdir}
echo version: %{_version}
echo buildroot: %{buildroot}

libfile="libtaos.so"
pkg_libfile="libtaos.so.%{_version}"
nativelibfile="libtaosnative.so"
pkg_nativelibfile="libtaosnative.so.%{_version}"
wslibfile="libtaosws.so"
pkg_wslibfile="libtaosws.so.%{_version}"
pyudflibfile="libtaospyudf.so"
pkg_pyudflibfile="libtaospyudf.so.%{_version}"

# create install path, and cp file
mkdir -p %{buildroot}%{homepath}/bin
mkdir -p %{buildroot}%{homepath}/cfg
#mkdir -p %{buildroot}%{homepath}/connector
mkdir -p %{buildroot}%{homepath}/driver
mkdir -p %{buildroot}%{homepath}/examples
mkdir -p %{buildroot}%{homepath}/include
#mkdir -p %{buildroot}%{homepath}/init.d
mkdir -p %{buildroot}%{homepath}/script

if [ -f %{_communitypackagingdir}/cfg/taosd.service ]; then
    cp %{_communitypackagingdir}/cfg/taosd.service %{buildroot}%{homepath}/cfg
fi

cp %{_communitypackagingdir}/cfg/taos.cfg         %{buildroot}%{homepath}/cfg
if [ -f %{_compiledir}/test/cfg/taosadapter.toml ]; then
    cp %{_compiledir}/test/cfg/taosadapter.toml         %{buildroot}%{homepath}/cfg
fi
if [ -f %{_compiledir}/test/cfg/taosadapter.service ]; then
    cp %{_compiledir}/test/cfg/taosadapter.service %{buildroot}%{homepath}/cfg
fi

if [ -f %{_compiledir}/test/cfg/taoskeeper.toml ]; then
    cp %{_compiledir}/test/cfg/taoskeeper.toml %{buildroot}%{homepath}/cfg ||:
fi

if [ -f %{_compiledir}/test/cfg/taoskeeper.service ]; then
    cp %{_compiledir}/test/cfg/taoskeeper.service %{buildroot}%{homepath}/cfg ||:
fi

if [ -f %{_taosxdir}/explorer/server/examples/explorer.service ]; then
    cp %{_taosxdir}/explorer/server/examples/explorer.service %{buildroot}%{homepath}/cfg/taos-explorer.service ||:
fi

if [ -f %{_taosxdir}/explorer/server/examples/explorer.toml ]; then
    cp %{_taosxdir}/explorer/server/examples/explorer.toml %{buildroot}%{homepath}/cfg ||:
fi

#cp %{_communitypackagingdir}/rpm/taosd            %{buildroot}%{homepath}/init.d
cp %{_communitypackagingdir}/tools/post.sh        %{buildroot}%{homepath}/script
cp %{_communitypackagingdir}/tools/preun.sh       %{buildroot}%{homepath}/script
cp %{_communitypackagingdir}/tools/startPre.sh    %{buildroot}%{homepath}/bin
cp %{_communitypackagingdir}/tools/set_core.sh    %{buildroot}%{homepath}/bin
cp %{_communitypackagingdir}/tools/taosd-dump-cfg.gdb    %{buildroot}%{homepath}/bin
cp %{_compiledir}/build/bin/taos                    %{buildroot}%{homepath}/bin
cp %{_compiledir}/build/bin/taosd                   %{buildroot}%{homepath}/bin
cp %{_compiledir}/build/bin/taosudf                 %{buildroot}%{homepath}/bin
cp %{_compiledir}/build/bin/taosBenchmark           %{buildroot}%{homepath}/bin
cp %{_compiledir}/build/bin/taosdump                %{buildroot}%{homepath}/bin
cp %{_compiledir}/build/bin/taosmqtt                %{buildroot}%{homepath}/bin
cp %{_compiledir}/build/bin/taosgen                 %{buildroot}%{homepath}/bin

cp %{_internalpackagingdir}/start-all.sh  %{buildroot}%{homepath}/bin
cp %{_internalpackagingdir}/reconcile-tsdb-nodes.sh  %{buildroot}%{homepath}/bin
cp %{_internalpackagingdir}/stop-all.sh  %{buildroot}%{homepath}/bin
sed -i "s/versionType=\"enterprise\"/versionType=\"community\"/g" %{buildroot}%{homepath}/bin/start-all.sh
sed -i "s/versionType=\"enterprise\"/versionType=\"community\"/g" %{buildroot}%{homepath}/bin/stop-all.sh

# taos-explorer: prefer package_inputs (stripped), then taosx cargo, then cmake output
pkg_inputs_explorer=$(find "%{_compiledir}/taos-xservice/package_inputs" -path "*/taosx/bin/taos-explorer" 2>/dev/null | head -1)
if [ -n "${pkg_inputs_explorer}" ] && [ -f "${pkg_inputs_explorer}" ]; then
    cp ${pkg_inputs_explorer} %{buildroot}%{homepath}/bin
elif [ -f %{_taosxdir}/target/release/taos-explorer ]; then
    cp %{_taosxdir}/target/release/taos-explorer %{buildroot}%{homepath}/bin
elif [ -f %{_compiledir}/build/bin/taos-explorer ]; then
    cp %{_compiledir}/build/bin/taos-explorer %{buildroot}%{homepath}/bin
fi

if [ -f %{_compiledir}/build/bin//taoskeeper ]; then
    cp %{_compiledir}/build/bin//taoskeeper %{buildroot}%{homepath}/bin
fi

if [ -f %{_compiledir}/build/bin/taosadapter ]; then
    cp %{_compiledir}/build/bin/taosadapter                    %{buildroot}%{homepath}/bin
fi
cp %{_compiledir}/build/lib/${libfile}              %{buildroot}%{homepath}/driver/${pkg_libfile}
cp %{_compiledir}/build/lib/${nativelibfile}        %{buildroot}%{homepath}/driver/${pkg_nativelibfile}
cp %{_compiledir}/build/lib/${wslibfile}            %{buildroot}%{homepath}/driver/${pkg_wslibfile} ||:
if [ -f "%{_compiledir}/build/lib/${pyudflibfile}" ]; then
    cp %{_compiledir}/build/lib/${pyudflibfile}     %{buildroot}%{homepath}/driver/${pkg_pyudflibfile} ||:
fi
cp %{_communitysourcedir}/include/client/taos.h          %{buildroot}%{homepath}/include
cp %{_communitysourcedir}/include/common/taosdef.h       %{buildroot}%{homepath}/include
cp %{_communitysourcedir}/include/util/taoserror.h       %{buildroot}%{homepath}/include
cp %{_communitysourcedir}/include/util/tdef.h            %{buildroot}%{homepath}/include
cp %{_communitysourcedir}/include/libs/function/taosudf.h       %{buildroot}%{homepath}/include
[ -f %{_compiledir}/build/include/taosws.h ] && cp %{_compiledir}/build/include/taosws.h            %{buildroot}%{homepath}/include ||:
#cp -r %{_compiledir}/../src/connector/python        %{buildroot}%{homepath}/connector
#cp -r %{_compiledir}/../src/connector/go            %{buildroot}%{homepath}/connector
#cp -r %{_compiledir}/../src/connector/nodejs        %{buildroot}%{homepath}/connector
#cp %{_compiledir}/build/lib/taos-jdbcdriver*.*      %{buildroot}%{homepath}/connector ||:
# Example code was consolidated into docs/examples, but the layout inside the
# package is frozen: the shipped subset and the historical directory names
# (`C#`, `nodejs`) come from packaging/examples-manifest.txt.
_examples_dir="%{_communitysourcedir}/docs/examples"
_examples_manifest="%{_communitysourcedir}/packaging/examples-manifest.txt"
while read -r ex_group ex_dst ex_src; do
    case "${ex_group}" in "" | \#*) continue ;; esac
    if [ "${ex_group}" != all ] && [ "${ex_group}" != debrpm ]; then
        continue
    fi
    if [ ! -f "${_examples_dir}/${ex_src}" ]; then
        echo "ERROR: example source missing: ${ex_src} (see ${_examples_manifest})" >&2
        exit 1
    fi
    # Keep the path below the language directory so that same-named files
    # (Program.cs, main.go, ...) do not overwrite each other.
    ex_rel="${ex_src#*/}"
    mkdir -p %{buildroot}%{homepath}/examples/${ex_dst}/$(dirname "${ex_rel}")
    cp "${_examples_dir}/${ex_src}" %{buildroot}%{homepath}/examples/${ex_dst}/${ex_rel}
done < "${_examples_manifest}"

if [ -f %{_compiledir}/build/bin/jemalloc-config ]; then
    mkdir -p %{buildroot}%{homepath}/jemalloc/ ||:
    mkdir -p %{buildroot}%{homepath}/jemalloc/include/jemalloc/ ||:
    mkdir -p %{buildroot}%{homepath}/jemalloc/lib/ ||:
    mkdir -p %{buildroot}%{homepath}/jemalloc/lib/pkgconfig ||:

    cp %{_compiledir}/build/bin/jemalloc-config %{buildroot}%{homepath}/jemalloc/bin
    if [ -f %{_compiledir}/build/bin/jemalloc.sh ]; then
        cp %{_compiledir}/build/bin/jemalloc.sh %{buildroot}%{homepath}/jemalloc/bin
    fi
    if [ -f %{_compiledir}/build/bin/jeprof ]; then
        cp %{_compiledir}/build/bin/jeprof %{buildroot}%{homepath}/jemalloc/bin
    fi
    if [ -f %{_compiledir}/build/include/jemalloc/jemalloc.h ]; then
        cp %{_compiledir}/build/include/jemalloc/jemalloc.h %{buildroot}%{homepath}/jemalloc/include/jemalloc/
    fi
    if [ -f %{_compiledir}/build/lib/libjemalloc.so.2 ]; then
        cp %{_compiledir}/build/lib/libjemalloc.so.2 %{buildroot}%{homepath}/jemalloc/lib
        ln -sf libjemalloc.so.2 %{buildroot}%{homepath}/jemalloc/lib/libjemalloc.so
    fi
#    if [ -f %{_compiledir}/build/lib/libjemalloc.a ]; then
#        cp %{_compiledir}/build/lib/libjemalloc.a %{buildroot}%{homepath}/jemalloc/lib
#    fi
#    if [ -f %{_compiledir}/build/lib/libjemalloc_pic.a ]; then
#        cp %{_compiledir}/build/lib/libjemalloc_pic.a %{buildroot}%{homepath}/jemalloc/lib
#    fi
    if [ -f %{_compiledir}/build/lib/pkgconfig/jemalloc.pc ]; then
        cp %{_compiledir}/build/lib/pkgconfig/jemalloc.pc %{buildroot}%{homepath}/jemalloc/lib/pkgconfig
    fi
fi
ls -al %{buildroot}%{homepath}/bin
command -v tree >/dev/null 2>&1 && tree -L 5 || :
echo "==============================copying files done"
#Scripts executed before installation
%pre
%include %{_communitypackagingdir}/tools/warn-package-stream-upgrade.sh
if [ -f /var/lib/taos/dnode/dnodeCfg.json ]; then
  echo -e "The default data directory \033[41;37m/var/lib/taos\033[0m contains old data of tdengine 2.x, please clear it before installing!"
  exit 1
fi
csudo=""
if [ "$(id -u)" -eq 0 ]; then
    csudo=""
elif command -v sudo > /dev/null 2>&1; then
    csudo="sudo "
fi

for installed_package in '%{name}' tdengine; do
    if installed_version=$(rpm -q --queryformat '%%{VERSION}\n' "$installed_package" 2>/dev/null); then
        warn_package_stream_upgrade "$installed_version" '%{version}' || :
        break
    fi
done

# Stop the service if running
if pidof taosd &> /dev/null; then
    if pidof systemd &> /dev/null; then
        ${csudo}systemctl stop taosd || :
    elif $(which service  &> /dev/null); then
        ${csudo}service taosd stop || :
    else
        pid=$(ps -ef | grep "taosd" | grep -v "grep" | awk '{print $2}')
        if [ -n "$pid" ]; then
           ${csudo}kill -9 $pid   || :
        fi
    fi
    echo "Stop taosd service success!"
    sleep 1
fi
# if taos.cfg already exist, remove it
if [ -f %{cfg_install_dir}/taos.cfg ]; then
    ${csudo}rm -f %{cfg_install_dir}/cfg/taos.cfg   || :
fi

# if taosadapter.toml already exist, remove it
if [ -f %{cfg_install_dir}/taosadapter.toml ]; then
    ${csudo}rm -f %{cfg_install_dir}/cfg/taosadapter.toml || :
fi

# there can not libtaos.so*, otherwise ln -s  error
${csudo}rm -f %{homepath}/driver/libtaos*   || :

#Scripts executed after installation
%post
csudo=""
if [ "$(id -u)" -eq 0 ]; then
    csudo=""
elif command -v sudo > /dev/null 2>&1; then
    csudo="sudo "
fi
cd %{homepath}/script
${csudo}./post.sh

# Scripts executed before uninstall
%preun
csudo=""
if [ "$(id -u)" -eq 0 ]; then
    csudo=""
elif command -v sudo > /dev/null 2>&1; then
    csudo="sudo "
fi
# only remove package to call preun.sh, not but update(2)
if [ $1 -eq 0 ];then
  #cd %{homepath}/script
  #${csudo}./preun.sh

  if [ -f %{homepath}/script/preun.sh ]; then
    cd %{homepath}/script
    ${csudo}./preun.sh
  else
    bin_link_dir="/usr/bin"
    lib_link_dir="/usr/lib"
    lib64_link_dir="/usr/lib64"
    inc_link_dir="/usr/include"

    data_link_dir="/usr/local/taos/data"
    log_link_dir="/usr/local/taos/log"
    cfg_link_dir="/usr/local/taos/cfg"

    # Remove all links
    ${csudo}rm -f ${bin_link_dir}/taos       || :
    ${csudo}rm -f ${bin_link_dir}/taosd      || :
    ${csudo}rm -f ${bin_link_dir}/taosudf    || :
    ${csudo}rm -f ${bin_link_dir}/taosadapter       || :
    ${csudo}rm -f ${bin_link_dir}/taoskeeper       || :
    ${csudo}rm -f ${bin_link_dir}/taosdump       || :
    ${csudo}rm -f ${bin_link_dir}/taosBenchmark       || :
    ${csudo}rm -f ${bin_link_dir}/taosmqtt    || :
    ${csudo}rm -f ${bin_link_dir}/taosgen    || :
    ${csudo}rm -f ${cfg_link_dir}/*          || :
    ${csudo}rm -f ${inc_link_dir}/taos.h     || :
    ${csudo}rm -f ${inc_link_dir}/taosdef.h     || :
    ${csudo}rm -f ${inc_link_dir}/taoserror.h     || :
    ${csudo}rm -f ${inc_link_dir}/tdef.h     || :
    ${csudo}rm -f ${inc_link_dir}/taosudf.h     || :  
    ${csudo}rm -f ${inc_link_dir}/taows.h     || :    
    ${csudo}rm -f ${lib_link_dir}/libtaos.so  || :
    ${csudo}rm -f ${lib_link_dir}/libtaosnative.so  || :
    ${csudo}rm -f ${lib64_link_dir}/libtaosnative.so  || :
    ${csudo}rm -f ${lib_link_dir}/libtaosws.so  || :
    ${csudo}rm -f ${lib64_link_dir}/libtaosws.so  || :
    ${csudo}rm -f ${lib_link_dir}/libtaospyudf.*  || :
    ${csudo}rm -f ${lib64_link_dir}/libtaospyudf.*  || :

    ${csudo}rm -f ${log_link_dir}            || :
    ${csudo}rm -f ${data_link_dir}           || :

    pid=$(ps -ef | grep "taosd" | grep -v "grep" | awk '{print $2}')
    if [ -n "$pid" ]; then
      ${csudo}kill -9 $pid   || :
    fi
  fi
fi

# Scripts executed after uninstall
%postun

# clean build dir
%clean
csudo=""
if [ "$(id -u)" -eq 0 ]; then
    csudo=""
elif command -v sudo > /dev/null 2>&1; then
    csudo="sudo "
fi
${csudo}rm -rf %{buildroot}

#Specify the files to be packaged
%files
/*
#%doc

#Setting default permissions
%defattr  (-,root,root,0755)
#%{prefix}

#%changelog
