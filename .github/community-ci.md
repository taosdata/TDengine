# Community PR smoke tests

| GitHub-hosted runner | `main` PR coverage |
| --- | --- |
| Ubuntu 24.04 x64 | Existing Release build and Benchmark read/write check, then community pytest smoke |
| Windows Server 2022 x64 | Community Release server and native client build with MSVC, then the same pytest smoke list |
| Other Ubuntu/macOS runners | Existing build and Benchmark checks unchanged |

The [smoke list](../test/ci/github-smoke.txt) covers database names, table metadata, statement binding, query ordering, topic DDL (not consumption), and realtime stream output. Enterprise authorization is excluded. The Windows dependency setup omits `faster-fifo`, which has no Windows wheel and is not needed by these cases. Both runners test their own build artifacts, do not use external services, and publish JUnit results and available server logs. Case durations are reported without a 30-minute completion requirement.

2026-12-03: Add the shared community smoke list and the GitHub-hosted Windows job for `main`. The `3.3.6` self-hosted Windows workflow and fork PR approval policy are unchanged. This is CI coverage, not a change to the supported product platforms.

2026-12-03: The first run built successfully on both runners. Stage and check the Windows client runtime DLLs explicitly, make the statement test use a UTC timestamp literal, and scope stream cleanup to the test database so the topic test can run before it. Both runners still use the same six cases.
