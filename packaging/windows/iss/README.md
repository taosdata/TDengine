# Windows Inno Setup sources

Canonical directory: `source/taos-community/packaging/windows/iss`.

All TSDB installer templates and shared VC/FQ includes live here. Edit these owners; obsolete template entrypoints under tools, oem_release_cfg and windows have been removed.

| Template | Role | Resource directory |
| --- | --- | --- |
| server.iss / core.iss | Enterprise full/core | packaging/windows |
| client.iss | Enterprise client | packaging/tools |
| community-client.iss / community-server.iss | Community roles | taos-community/packaging/tools |
| oem-client.iss / oem-server.iss | Existing OEM roles | packaging/oem_release_cfg |

`core.iss` includes `server.iss`; Lite is generated from `server.iss` by release tooling. Templates set `SourceDir` from their own source location, so compiling the canonical file selects the original assets. Five `.issinc` files in this directory are the only implementations; old include entrypoints and inactive legacy 32/64-bit templates have been removed.

The unified directory belongs to the monorepo layout (`taos-internal` / `taos-community`). Historical tags retain their historical paths; platform release code must capability-detect this directory and fall back to tag-local old paths. Source releases using old `enterprise` / `community` names retain a community resource-directory fallback; both source trees and their original resources are still required.

Community server keeps its historical broad payload separately from the restricted client role. Moving templates does not normalize role-specific payload, AppId, registration, or uninstall behavior. TDgpt and taosx are separate products and keep their product-owned templates.

Migration mapping, platform callers, deletion candidates, and known gaps: [Windows ISS migration review](migration.md).

Enterprise Client preserves FQ provider dependencies through `client_fq_files.issinc` and shared SQL Server / Oracle runtime handling. Community Client has no FQ runtime. Neither Client packages `taospyudf`. Provider DLLs stay in the installation directory rather than System32.
