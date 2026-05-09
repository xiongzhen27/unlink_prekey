# Redis Key 清理平台 — 详细设计文档

## 1. 概述

### 1.1 项目背景

在日常 Redis 运维中，经常需要对 Redis 集群中指定前缀的 Key 进行批量清理。传统方式依赖手工执行 `redis-cli` 命令或运行 Python/Shell 脚本，存在操作繁琐、缺乏进度追踪、无法审计历史记录等问题。

本项目提供一个 **Web 化的 API 服务**，通过统一的 HTTP 接口和前端管理界面，实现对 Redis 集群中指定前缀 Key 的安全批量删除，支持主备（Standalone）和分片集群（Cluster）两种架构。

### 1.2 设计目标

| 目标 | 说明 |
|------|------|
| 安全删除 | 使用 Redis `UNLINK` 命令异步删除，不阻塞 Redis 主线程 |
| 双模式支持 | 支持主备/单机（standalone）和分片集群（cluster）两种架构 |
| 异步执行 | 提交任务后立即返回，后台异步执行，支持进度查询和任务取消 |
| 任务持久化 | 任务记录和执行日志持久化到 MongoDB，重启不丢失 |
| 操作可视化 | 内嵌 Web 前端页面，支持创建任务、查看进度、查看日志 |
| 部署简单 | 单一二进制文件 + 配置文件，前端通过 `embed` 打包进二进制 |

### 1.3 技术选型

| 组件 | 技术 | 版本 | 说明 |
|------|------|------|------|
| 语言 | Go | 1.21+ | 编译为静态链接二进制，跨平台部署 |
| HTTP 框架 | Gin | v1.9.1 | 高性能 HTTP 路由框架 |
| Redis 客户端 | go-redis | v9.5.1 | 支持 Standalone 和 Cluster 模式 |
| 数据库 | MongoDB | — | 持久化任务记录和执行日志 |
| MongoDB 驱动 | mongo-driver | v1.15.0 | 官方 Go 驱动 |
| 配置管理 | BurntSushi/toml | v1.3.2 | TOML 格式配置文件解析 |
| 前端 | 原生 HTML/CSS/JS | — | 通过 Go embed 嵌入二进制 |

---

## 2. 系统架构

### 2.1 整体架构

```
┌─────────────────────────────────────────────────────────┐
│                      浏览器 (Web UI)                      │
│   创建任务 · 查看任务列表 · 实时进度 · 查看执行日志        │
└────────────────────────┬────────────────────────────────┘
                         │ HTTP (REST API)
┌────────────────────────▼────────────────────────────────┐
│                    Gin HTTP Server                       │
│  ┌──────────┐  ┌──────────────┐  ┌──────────────────┐   │
│  │ Handler  │→ │ RedisService │→ │  TaskManager     │   │
│  │ (路由层)  │  │ (业务逻辑层)  │  │  (任务管理层)     │   │
│  └──────────┘  └──────┬───────┘  └────────┬─────────┘   │
│                       │                    │              │
│              ┌────────▼────────┐  ┌────────▼─────────┐   │
│              │  Redis Client   │  │   MongoStore     │   │
│              │ (go-redis v9)   │  │  (mongo-driver)  │   │
│              └────────┬────────┘  └────────┬─────────┘   │
└───────────────────────┼────────────────────┼─────────────┘
                        │                    │
              ┌─────────▼──────┐   ┌─────────▼──────┐
              │  Redis 集群     │   │   MongoDB      │
              │ (主备/分片)     │   │ (任务+日志存储)  │
              └────────────────┘   └────────────────┘
```

### 2.2 分层结构

```
unlink_prekey/
├── main.go                      # 程序入口：配置加载、依赖注入、启动 HTTP 服务
├── unlink_prekey.toml            # TOML 配置文件
├── config/
│   └── config.go                # 配置结构体定义和加载逻辑
├── model/
│   └── model.go                 # 数据模型：请求/响应/任务/日志/MongoDB 文档
├── store/
│   └── mongo.go                 # MongoDB 持久化层（CRUD 操作）
├── service/
│   ├── task_manager.go          # 任务管理器：内存运行时状态 + MongoDB 持久化
│   └── redis_service.go         # 核心业务逻辑：SCAN + UNLINK 执行引擎
├── handler/
│   └── handler.go               # HTTP Handler 层：RESTful API 路由处理
├── static/
│   └── index.html               # 前端页面（embed 嵌入二进制）
└── docs/
    └── design.md                # 本文档
```

---

## 3. 数据模型设计

### 3.1 MongoDB 集合设计

数据库名：`unlink_prekey`（可配置）

#### 3.1.1 tasks 集合

存储每个清理任务的元数据和执行状态。

| 字段 | 类型 | 说明 |
|------|------|------|
| `_id` | string | 任务 ID（UUID） |
| `cluster_id` | string | Redis 集群标识，如 `kdb_394794` |
| `mode` | string | 集群模式：`standalone` / `cluster` |
| `addresses` | []string | Redis 节点地址列表 |
| `password` | string | Redis 密码 |
| `db` | int | 数据库编号（仅 standalone 模式） |
| `pattern` | string | 匹配模式，如 `aaa*` |
| `batch_size` | int64 | 每次 SCAN 返回的 key 数量 |
| `scan_interval_ms` | int | SCAN 间隔毫秒数 |
| `dry_run` | bool | 是否为预演模式 |
| `status` | string | 任务状态：`running` / `paused` / `completed` / `failed` / `cancelled` |
| `progress.scanned_keys` | int64 | 已扫描 key 数 |
| `progress.deleted_keys` | int64 | 已删除 key 数 |
| `progress.current_node` | string | 当前处理节点地址 |
| `started_at` | ISODate | 任务开始时间 |
| `finished_at` | ISODate | 任务结束时间（可选） |
| `error` | string | 错误信息（可选） |

**索引：**
- `{started_at: -1}` — 按时间倒序查询任务列表

#### 3.1.2 task_logs 集合

存储每个任务的执行日志明细。

| 字段 | 类型 | 说明 |
|------|------|------|
| `task_id` | string | 关联的任务 ID |
| `time` | ISODate | 日志时间戳 |
| `level` | string | 日志级别：`INFO` / `WARN` / `ERROR` |
| `message` | string | 日志内容 |

**索引：**
- `{task_id: 1, time: 1}` — 按任务 ID + 时间顺序查询日志

### 3.2 运行时数据结构

```
Task (内存)
├── ID            string         // 任务 ID
├── Request       UnlinkRequest  // 原始请求参数
├── Status        TaskStatus     // 当前状态
├── Progress      TaskProgress   // 实时进度
├── StartedAt     time.Time      // 开始时间
├── CancelFunc    func()         // context 取消函数（仅内存）
├── Logger        *TaskLogger    // 日志写入器（写入 MongoDB）
└── PauseCtrl     *PauseCtrl     // 暂停/恢复控制器（仅内存）
```

> `CancelFunc`、`Logger` 和 `PauseCtrl` 仅存在于内存中，不持久化。任务完成或取消后从内存 map 中移除。

### 3.3 任务状态机

```
            ┌──────────┐
            │ running  │◄──────────┐
            └────┬─────┘           │ 恢复(resume)
                 │                 │
        ┌────────┼────────┐  ┌─────┴──────┐
        ▼        ▼        ▼  │   paused   │
  ┌──────────┐ ┌────────┐ ┌──┴────────────┤
  │completed │ │ failed │ │  cancelled    │
  └──────────┘ └────────┘ └───────────────┘
```

- running → paused（暂停）
- paused → running（恢复）
- running / paused → cancelled（取消）

| 状态 | 触发条件 |
|------|----------|
| `running` | 任务创建时立即进入，或从 paused 恢复 |
| `paused` | 用户通过 API 暂停运行中的任务，SCAN 循环阻塞等待 |
| `completed` | 所有节点 SCAN 游标归零，全部处理完成 |
| `failed` | Redis 连接失败、SCAN/UNLINK 执行异常 |
| `cancelled` | 用户通过 API 取消运行中或暂停中的任务 |

---

## 4. 核心流程设计

### 4.1 任务提交流程

```
用户提交请求 (POST /api/v1/redis/unlink-keys)
    │
    ▼
Handler: 参数校验 (binding + 业务校验 + pattern 防呆)
    │  └── 禁止纯通配符（如 *），防止误删所有 key
    ▼
RedisService.SubmitUnlinkTask()
    ├── 填充默认值 (batch_size=100, scan_interval_ms=100)
    ├── 生成 UUID 作为 task_id
    ├── 创建 context.WithCancel
    ├── 创建 TaskLogger (写入 MongoDB)
    ├── TaskManager.Add() → 持久化到 MongoDB + 内存缓存
    ├── 启动 goroutine 异步执行
    └── 立即返回 Task 信息 (HTTP 202)
```

### 4.2 Standalone（主备/单机）执行流程

```
unlinkStandalone()
    │
    ├── redis.NewClient() 连接单个节点
    ├── Ping() 验证连通性
    └── scanAndUnlink() 循环执行
         │
         ├── SCAN cursor pattern COUNT batch_size
         ├── UNLINK key1 key2 ... keyN (批量)
         ├── 更新进度到 MongoDB
         ├── Sleep(scan_interval_ms)
         └── 直到 cursor == 0
```

### 4.3 Cluster（分片集群）执行流程

```
unlinkCluster()
    │
    ├── redis.NewClusterClient() 连接集群
    ├── Ping() 验证连通性
    ├── CLUSTER SLOTS → 获取所有 master 节点地址
    │
    └── 遍历每个 master 节点:
         ├── redis.NewClient() 直连该 master
         └── scanAndUnlink() 循环执行
              │
              ├── SCAN cursor pattern COUNT batch_size
              ├── UNLINK key (逐个执行，避免 CROSSSLOT 错误)
              ├── 更新进度到 MongoDB
              ├── Sleep(scan_interval_ms)
              └── 直到 cursor == 0
```

> **关键设计点：** 分片集群模式下，不同 key 可能分布在不同 hash slot，因此必须逐个 key 执行 `UNLINK`，而非批量操作。单个 key UNLINK 失败仅记录 WARN 日志，不中断整个任务。

### 4.4 SCAN + UNLINK 核心循环

```go
scanAndUnlink(ctx, task, rdb, nodeAddr):
    cursor = 0
    loop:
        检查 ctx 是否被取消
        检查是否暂停 → 暂停则阻塞等待恢复或取消
        keys, nextCursor = SCAN cursor pattern COUNT batch_size

        if DryRun:
            仅记录匹配数量，不执行删除
        elif Cluster 模式:
            逐个 key 执行 UNLINK（避免 CROSSSLOT）
        else:
            批量 UNLINK keys...

        更新进度 → MongoDB (scanned_keys, deleted_keys, current_node)

        if nextCursor == 0:
            break  // 扫描完成
        cursor = nextCursor
        sleep(scan_interval_ms)
```

### 4.5 任务暂停/恢复流程

```
用户发送 PUT /api/v1/redis/tasks/:id/pause
    │
    ▼
Handler: 从内存获取运行中的任务
    │
    ▼
调用 task.PauseCtrl.Pause() → 设置暂停标记
    │
    ▼
goroutine 在下一轮 SCAN 前调用 WaitIfPaused() → 阻塞等待
    │
    ▼
TaskManager.SetStatusOnly(paused) → 更新 MongoDB 状态（不移除内存引用）
```

```
用户发送 PUT /api/v1/redis/tasks/:id/resume
    │
    ▼
Handler: 从内存获取运行中的任务
    │
    ▼
调用 task.PauseCtrl.Resume() → 发送恢复信号到 channel
    │
    ▼
goroutine 的 WaitIfPaused() 返回 → 继续 SCAN 循环
    │
    ▼
TaskManager.SetStatusOnly(running) → 更新 MongoDB 状态
```

### 4.6 任务取消流程

```
用户发送 DELETE /api/v1/redis/tasks/:id
    │
    ▼
Handler: 从内存获取运行中的任务
    │
    ├── 若暂停中：先 Resume() 唤醒 goroutine
    ▼
调用 task.CancelFunc() → 触发 context.Cancel
    │
    ▼
goroutine 中 select <-ctx.Done() 感知到取消
    │
    ▼
TaskManager.SetStatus(cancelled) → 更新 MongoDB + 从内存移除
```

---

## 5. API 接口设计

### 5.1 接口总览

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/` | Web 管理界面 |
| GET | `/health` | 健康检查 |
| POST | `/api/v1/redis/unlink-keys` | 提交批量删除任务 |
| GET | `/api/v1/redis/tasks` | 查询任务列表（分页） |
| GET | `/api/v1/redis/tasks/:id` | 查询单个任务详情 |
| GET | `/api/v1/redis/tasks/:id/logs` | 获取任务执行日志 |
| PUT | `/api/v1/redis/tasks/:id/pause` | 暂停运行中的任务 |
| PUT | `/api/v1/redis/tasks/:id/resume` | 恢复暂停的任务 |
| DELETE | `/api/v1/redis/tasks/:id` | 取消运行中或暂停中的任务 |

### 5.2 统一响应格式

```json
{
  "code": 200,
  "message": "success",
  "data": {}
}
```

### 5.3 POST /api/v1/redis/unlink-keys

**请求体：**

```json
{
  "cluster_id": "kdb_394794",
  "mode": "cluster",
  "addresses": ["10.197.0.81:7016", "10.197.0.74:7049", "10.197.0.37:7014"],
  "password": "xxxxxxxxx",
  "db": 0,
  "pattern": "aaa*",
  "batch_size": 100,
  "scan_interval_ms": 100,
  "dry_run": false
}
```

**参数说明：**

| 参数 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|--------|------|
| cluster_id | string | 是 | — | Redis 集群标识（如 `kdb_xxx`） |
| mode | string | 是 | — | `standalone`（主备/单机）或 `cluster`（分片集群） |
| addresses | []string | 是 | — | Redis 地址列表，standalone 模式仅填一个 |
| password | string | 否 | 空 | Redis 认证密码 |
| db | int | 否 | 0 | 数据库编号，仅 standalone 模式生效 |
| pattern | string | 是 | — | SCAN 匹配模式（如 `aaa*`、`*aaa*`），禁止纯通配符 |
| batch_size | int64 | 否 | 100 | 每次 SCAN 的 COUNT 参数，范围 10-10000 |
| scan_interval_ms | int | 否 | 100 | SCAN 轮次间隔（毫秒），范围 10-5000 |
| dry_run | bool | 否 | false | 预演模式，仅统计不实际删除 |

**响应 (202)：**

```json
{
  "code": 202,
  "message": "任务已提交",
  "data": {
    "task_id": "550e8400-e29b-41d4-a716-446655440000",
    "cluster_id": "kdb_394794",
    "status": "running",
    "progress": { "scanned_keys": 0, "deleted_keys": 0, "current_node": "" },
    "pattern": "aaa*",
    "mode": "cluster",
    "addresses": ["10.197.0.81:7016", "10.197.0.74:7049"],
    "dry_run": false,
    "started_at": "2026-05-09T10:27:02Z"
  }
}
```

### 5.4 GET /api/v1/redis/tasks

**查询参数：**

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| page | int | 1 | 页码，从 1 开始 |
| page_size | int | 10 | 每页条数，可选 10 / 50 / 100 |

**响应：**

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "tasks": [ ... ],
    "total": 128,
    "page": 1,
    "page_size": 10
  }
}
```

### 5.5 GET /api/v1/redis/tasks/:id/logs

**响应：**

```json
{
  "code": 200,
  "message": "success",
  "data": [
    {
      "task_id": "550e8400-...",
      "time": "2026-05-09T10:27:02.517Z",
      "level": "INFO",
      "message": "任务已创建 | 集群ID: kdb_394794 | 模式: cluster | 匹配模式: aaa* | DryRun: false"
    },
    {
      "task_id": "550e8400-...",
      "time": "2026-05-09T10:27:02.533Z",
      "level": "INFO",
      "message": "发现 3 个 master 节点: [10.197.0.37:7014 10.197.0.74:7049 10.197.0.81:7016]"
    }
  ]
}
```

---

## 6. 配置文件设计

配置文件格式为 TOML，默认路径 `unlink_prekey.toml`，可通过 `-config` 参数指定。

```toml
[server]
# 服务监听端口
port = 8080
# 运行模式: debug / release
mode = "release"

[mongo]
# MongoDB 主机地址
host = "10.19.214.65"
# MongoDB 端口
port = 27017
# 用户名（无认证留空）
username = "admin"
# 密码（无认证留空）
password = "your_password"
# 数据库名
database = "unlink_prekey"
# 认证数据库
auth_source = "admin"
```

**MongoDB URI 拼接规则：**

- 有认证：`mongodb://username:password@host:port/?authSource=admin`
- 无认证：`mongodb://host:port`
- 用户名/密码中的特殊字符会自动 URL 编码

---

## 7. 前端设计

### 7.1 技术方案

前端采用单文件 HTML（`static/index.html`），通过 Go `embed` 机制编译时嵌入二进制，运行时不依赖外部文件。

- **CSS**：内联样式，参考 Ant Design 风格
- **JS**：原生 JavaScript，通过 `fetch` 调用后端 API
- **无第三方依赖**：不引入 React/Vue 等框架，保持轻量

### 7.2 功能模块

| 模块 | 功能 |
|------|------|
| 创建清理任务 | 表单输入集群 ID、模式、地址、密码、Pattern 等参数 |
| 任务列表 | 展示所有任务，显示集群 ID、模式、状态、扫描/删除进度，支持分页 |
| 自动刷新 | 有运行中或暂停中任务时每 3 秒自动刷新列表 |
| 日志弹窗 | 点击「日志」按钮查看任务执行日志，运行中/暂停中自动 2 秒轮询 |
| 暂停/恢复 | 运行中任务显示「暂停」按钮，暂停中任务显示「继续」按钮 |
| 取消任务 | 对运行中或暂停中的任务显示「取消」按钮 |
| 分页 | 支持翻页浏览，每页可选 10 / 50 / 100 条，显示总数和当前范围 |

### 7.3 轮询策略

| 场景 | 间隔 | 触发条件 |
|------|------|----------|
| 任务列表自动刷新 | 3 秒 | 存在 `running` 或 `paused` 状态的任务 |
| 日志弹窗自动刷新 | 2 秒 | 当前查看的任务处于 `running` 或 `paused` 状态 |
| 停止刷新 | — | 所有任务完成 / 弹窗关闭 |

---

## 8. 部署方案

### 8.1 编译

```bash
# 本机编译（Mac）
go build -o unlink_prekey .

# 交叉编译 Linux amd64
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o unlink_prekey_linux_amd64 .
```

### 8.2 部署文件清单

| 文件 | 说明 |
|------|------|
| `unlink_prekey` | 可执行文件（前端已嵌入） |
| `unlink_prekey.toml` | 配置文件（与二进制同目录或通过 -config 指定） |

### 8.3 启动命令

```bash
# 默认配置文件（同目录 unlink_prekey.toml）
./unlink_prekey

# 指定配置文件
./unlink_prekey -config /etc/unlink_prekey/unlink_prekey.toml
```

### 8.4 依赖服务

| 服务 | 版本要求 | 说明 |
|------|----------|------|
| MongoDB | 3.6+ | 存储任务记录和执行日志 |
| Redis | 4.0+ | 需支持 `UNLINK` 命令 |

---

## 9. 安全与注意事项

### 9.1 Redis 操作安全

- 使用 `UNLINK` 替代 `DEL`：`UNLINK` 在后台线程释放内存，不阻塞 Redis 主线程，适合删除大 Key
- 使用 `SCAN` 替代 `KEYS`：`SCAN` 是游标迭代，不会一次性阻塞 Redis
- 可配置 `batch_size` 和 `scan_interval_ms` 控制扫描节奏，避免对线上业务造成压力
- 分片集群模式下逐个 Key 执行 `UNLINK`，避免 `CROSSSLOT` 错误
- **Pattern 防呆校验**：去除 `*` 和 `?` 后必须包含实际字符，禁止 `*`、`**`、`*?*` 等纯通配符，防止误删全部 key

### 9.2 操作建议

1. **先预演后执行**：首次清理建议设置 `dry_run: true`，确认匹配 key 数量无误后再正式执行
2. **低峰期操作**：建议在业务低峰期执行批量删除
3. **适当调整参数**：大量 key 时可适当增大 `scan_interval_ms` 降低 Redis 负载
4. **密码安全**：MongoDB 中存储了 Redis 密码（用于任务重试场景），生产环境应确保 MongoDB 访问权限
5. **API 密码脱敏**：`TaskDoc` 的 `Password` 字段在 JSON 序列化时标记为 `json:"-"`，API 响应不会返回密码

### 9.3 局限性

- 任务记录仅存储在 MongoDB 中，不支持分布式部署（多实例同时运行可能产生冲突）
- 当前未实现 API 鉴权，生产使用建议在前端增加 Nginx 反向代理和访问控制
- 服务重启后，正在运行中的任务状态不会自动恢复（MongoDB 中状态仍为 `running`，但实际 goroutine 已停止）
