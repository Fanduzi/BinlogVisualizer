# DuckDB 临时存储（已移除）

> **状态：已移除。** 历史遗留的 DuckDB 临时明细存储（`--detail-store duckdb` 以及 `github.com/marcboeker/go-duckdb` CGO 依赖）已经移除。BinlogViz 现在以纯 Go（`CGO_ENABLED=0`）构建和分发，统一使用默认的有界流式聚合与匿名临时文件 spill 引擎。

## 迁移说明

- 推荐直接省略 `--detail-store`。
- `--detail-store none` 仍作为过渡期空操作保留，以确保显式传过 v0.19.0+ 默认值的脚本继续兼容。
- `--detail-store duckdb` 会以退出码 `3`（`usage`）失败，并给出指向默认有界流式与 spill 引擎的迁移提示。

## 为什么移除

自 v0.19.0 起，默认 analyze 路径已切换到有界流式聚合（`ReportAggregator`），并结合宽 `(表, 分钟)` 活动序列（ADR 0019）与复制延迟百分位的匿名临时文件 spill，完全不再打开 DuckDB。

仅为了这个不再需要的可选后端保留 `go-duckdb`，会让所有构建和发布被迫依赖 CGO 工具链、C++ 运行时链接、`manylinux2014` Linux 发布容器和 `distroless/cc` 镜像。移除 DuckDB 后，全仓彻底转为纯 Go（`CGO_ENABLED=0`），产出静态 Linux 二进制，并将容器运行镜像精简为 `gcr.io/distroless/static-debian12:nonroot`。

## 当前架构

关于当前纯 Go 流式处理、并行 Map-Reduce 与临时文件 spill 模型，见 [产品架构](architecture.zh-CN.md) 与 [ADR 0019](../adr/0019-activity-series-spill.md)。
