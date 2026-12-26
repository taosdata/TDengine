# lastcache_bench

`last` / `last_row` 的性能与正确性压测工具。写入走 **STMT2**（`taos_stmt2_*`），
避免 SQL 拼接本身成为瓶颈。

## 为什么是混布模型

不在多个 vnode 上分别测「密集表」和「稀疏表」，而是把两种形状放进**同一个库、同一批 vgroup**：

- **密集小表** `t_small0..t_small<N-1>`：`(ts, c1, c2, c3)`，每行三列都有值。
- **稀疏宽表** `t_wide0..t_wide<M-1>`：`(ts, w0..w<K-1>)`，第 k 列只在 `row % period(k) == 0`
  时写入，`period(k)` 从 2 指数增长到 2^21。于是 `LAST(wk)` 面对的 null 游程从 1 行
  一直到整表。

理由很直接：`cacheLastSize` 是 per-vnode 的，混布下不存在一个对所有业务都正确的取值。
分开测出来的数字会掩盖这一点。

## 构建

```bash
# 方式一：源码树内
./build.sh /path/to/taos-community

# 方式二：CMake
cmake -S . -B build && cmake --build build
```

`libtaos` 解析顺序：`$TAOS_LIB_DIR` → `<root>/debug/build/lib` → 系统默认。

## 三个必跑场景

### M1 混布形状（索引体积 / 宽表点查 / 小表全表扫）

```bash
./lastcache_bench --mode=setup --ntables=100000 --nwide=20 --wcols=200 --rows=2000
./lastcache_bench --mode=write --cachemodel=none
./lastcache_bench --mode=write --cachemodel=both
```

关注：两次 `write` 的 rows/s 差值（写放大）、`--mode=read --query=widecol` 的 p99。

### M2 读写并发（锁竞争 / 写长尾）

```bash
./lastcache_bench --mode=mixed --seconds=60 --writers=8 --readers=16 --query=mix
```

关注：读 QPS 是否随 `--readers` 线性增长；写 rows/s 相对 M1 纯写的跌幅；
`p99 / p50` 比值（锁排队会把它拉高）。

### M3 冷启动风暴（重启后立即跑）

```bash
# 重启 taosd 后立刻执行，不要先跑任何其它查询
./lastcache_bench --mode=cold --seconds=30 --readers=16 --query=mix
```

关注：前 5 秒与稳态的 QPS 比值。验收口径是「vnode 立即可用，p99 不高于稳态 3 倍」，
而不是「预热需要多久」。

## 其它模式

| 模式 | 用途 |
| --- | --- |
| `verify` | 用 `c1`（行号计数器）和 `period(k)` 反推期望值，校验 `last` 结果 |
| `churn` | 写入 + 范围 DELETE + 周期性 DROP/CREATE，验证删除/DDL 下的一致性 |
| `all` | 依次执行 setup → 混合负载 → verify |

## 参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--mode` | `mixed` | setup / write / read / mixed / cold / churn / verify / all |
| `--query` | `mix` | point / widecol / stable / lastrow / mix |
| `--cachemodel` | `both` | none / last_row / last_value / both |
| `--cachesize` | 128 | MB |
| `--ntables` / `--nwide` | 100000 / 20 | 密集表 / 稀疏表数量 |
| `--wcols` | 200 | 宽表列数 |
| `--sparse-from` | 180 | 从第几列开始稀疏 |
| `--rows` | 2000 | 每表行数 |
| `--batch` | 200 | 每次 STMT2 exec 的行数 |
| `--writers` / `--readers` | 8 / 16 | 并发线程 |
| `--seconds` | 60 | 运行时长 |
| `--precreate` | 1 | 预建子表，避免 DDL 混入写路径 |

## 输出

每秒一行进度，结束时打印汇总：

```
  [  5.0s] qps=  182340 rows/s=    4200 err=0/0 p50=0.35ms p99=2.10ms
== mixed ==
  queries      : 10940400  (182340 qps)
  rows written : 252000    (4200 rows/s)
  latency      : p50=0.35ms p90=0.88ms p99=2.10ms p999=6.30ms
```

延迟直方图分辨率 10µs，满量程 1s，超过 1s 计入 overflow。

## 注意

- `setup` 会 `DROP DATABASE`，不要指向生产库。
- 默认 `VGROUPS 4`。测并发扩展性时同时改 `--vgroups` 与 `--readers`，否则测到的是单 vnode 的上限。
- 稀疏列的 `period` 上限是 2^21 行；当 `--rows` 小于 period 时，该列只有第 0 行有值，
  这正是「最坏情况」用例，`LAST(wk)` 需要一直扫到表首。

## 一键跑全部用例

`run_all_cases.sh` 按 `06-功能测试/Last 与 LastRow 持久化存储与升级重建 TS.md` 的用例表批量执行，
输出 CSV 与 Markdown 报告。

```bash
./run_all_cases.sh                                  # 全部可执行用例，B0 + B1
./run_all_cases.sh --quick                          # 缩小规模，验证脚本本身
./run_all_cases.sh --cases 'W-*,P-*'                # 只跑某几组
./run_all_cases.sh --configs B0,B1,T2               # 增加对照组
./run_all_cases.sh --restart-cmd 'systemctl restart taosd'   # 启用冷启动用例
./run_all_cases.sh --dry-run                        # 只打印将执行的命令
```

输出目录默认 `<工具目录>/results/<时间戳>/`：

| 文件 | 内容 |
| --- | --- |
| `report.md` | 环境、汇总表、跳过用例及原因、失败用例 |
| `summary.csv` | 每个用例一行的原始指标 |
| `<case>_<config>.log` | 该用例的完整输出 |
| `env.txt` | 机器、规模、能力探测结果 |

**用例选择与跳过**：脚本用 `--help` 探测 bench 的能力（`--column`、`--state`、
`--tbname-in`）以及是否给了 `--restart-cmd`，不支持或缺失的用例记为跳过并在报告里写明原因，
不会让整轮失败。这样等 bench 或引擎补齐后，同一脚本会自动开始跑对应用例。

**对照口径**：B0 是 `CACHEMODEL 'none'`，B1 是 `'both'`。T1/T2/T3 需要引擎侧的
`sLastIndexEnable` / `sLastCacheEngine`，目前未实现，脚本会以 B1 的参数执行并打印提示。

**退出码**：全部通过为 0；出现运行失败、`verify` 非 OK 或读/写错误数非 0 时为 1。

## 100 万子表用例

`run_1m_case.sh` 对应 TS 的 M-05：100 万张密集子表（默认 20 行/表、`CACHESIZE=512MB`、`VGROUPS=4`），
依次执行 setup（预建 100 万子表）、纯写并 `FLUSH`、`verify`、`read point`、`read lastrow` 与
`read stable`，输出 `summary.csv` 与 `report.md`。

```bash
BENCH=/path/to/lastcache_bench ./run_1m_case.sh --port 6032 --out results/1m-enh
./run_1m_case.sh --no-stable          # 跳过 100 万子表全表 LAST（单次可能超过 1 秒）
./run_1m_case.sh --with-mix           # 额外运行 mix（高基数下可能触发查询超时）
```

100 万子表建表约 20-50 秒、内存约 1 GB、磁盘约 0.7 GB（空表）；写入采用 `--rows=20 --batch=20`
以控制总行数在 2000 万行。新建表耗时随机器性能变化，脚本内 `--ntables`、`--rows` 可调小用于冒烟。
默认 `CACHESIZE=512MB` 以容纳 100 万张表的末行缓存；用 `--cachesize=32` 可构造 LRU 未命中场景，
在已移除 RocksDB 的版本上这会显著落到原始数据读取路径。

**已知限制**：脚本不做 taosd 重启，冷启动用例需要 `--restart-cmd`；每个用例都会重建数据库，
所以 `--quick` 之外的完整一轮耗时主要花在 10 万张表的 setup 上。

