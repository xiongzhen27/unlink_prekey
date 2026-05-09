# Redis Key 清理平台

批量删除 Redis 集群指定前缀 key 的 API 服务 + Web 管理界面，使用 `UNLINK` 异步删除方式，支持主备和分片集群架构。

## 功能特性

- **Web 管理界面**: 浏览器访问即可创建任务、查看进度、查看日志
- **主备/单机模式 (standalone)**: 连接单个 Redis 实例，SCAN + UNLINK 批量删除
- **分片集群模式 (cluster)**: 自动发现所有 master 节点，逐节点 SCAN + UNLINK
- **集群 ID 标识**: 通过 `cluster_id`（如 `kdb_xxx`）标识 Redis 集群
- **异步任务**: 提交删除任务后立即返回 task_id，后台异步执行
- **实时日志**: 每个任务有独立的执行日志，记录每一步操作详情
- **进度查询**: 实时查看扫描/删除进度和当前处理节点
- **暂停/恢复**: 支持暂停运行中的任务，暂停后可继续执行
- **任务取消**: 支持取消运行中或暂停中的任务
- **防呆校验**: 禁止纯通配符 `*` 匹配，防止误删所有 key
- **分页查询**: 任务列表支持分页，每页可选 10/50/100 条
- **DryRun 模式**: 预览匹配的 key 数量，不实际删除

## 快速开始

```bash
# 编译
go build -o unlink_prekey .

# 交叉编译 Linux amd64
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o unlink_prekey_linux_amd64 .

# 启动（默认读取同目录 unlink_prekey.toml）
./unlink_prekey

# 指定配置文件路径
./unlink_prekey -config /path/to/unlink_prekey.toml
```

启动后访问 `http://localhost:<port>` 即可使用 Web 界面，端口在配置文件 `[server]` 中设置。

## API 接口

| 方法   | 路径                            | 说明             |
|--------|---------------------------------|------------------|
| POST   | `/api/v1/redis/unlink-keys`     | 提交批量删除任务 |
| GET    | `/api/v1/redis/tasks`           | 查看任务列表（分页） |
| GET    | `/api/v1/redis/tasks/:id`       | 查看任务详情     |
| GET    | `/api/v1/redis/tasks/:id/logs`  | 获取任务日志     |
| PUT    | `/api/v1/redis/tasks/:id/pause` | 暂停任务         |
| PUT    | `/api/v1/redis/tasks/:id/resume`| 恢复任务         |
| DELETE | `/api/v1/redis/tasks/:id`       | 取消任务         |

### 请求体示例

```json
{
  "cluster_id": "kdb_redis_001",
  "mode": "cluster",
  "addresses": ["172.16.49.209:7022", "172.16.48.231:7012"],
  "password": "your_password",
  "pattern": "aaa*",
  "batch_size": 50,
  "scan_interval_ms": 100,
  "dry_run": true
}
```

| 参数              | 类型     | 必填 | 说明                                                     |
|-------------------|----------|------|----------------------------------------------------------|
| cluster_id        | string   | 是   | Redis 集群标识，如 `kdb_xxx`                             |
| mode              | string   | 是   | `standalone`(主备/单机) 或 `cluster`(分片集群)           |
| addresses         | []string | 是   | Redis 地址列表，standalone 模式仅填一个                   |
| password          | string   | 否   | Redis 密码                                               |
| db                | int      | 否   | 数据库编号，仅 standalone 模式生效，默认 0                |
| pattern           | string   | 是   | 匹配模式，如 `aaa*`、`*aaa*`，禁止纯通配符 `*`           |
| batch_size        | int      | 否   | 每次 SCAN 返回的 key 数量，默认 100，范围 10-10000        |
| scan_interval_ms  | int      | 否   | 每次 SCAN 间隔毫秒数，默认 100，范围 10-5000              |
| dry_run           | bool     | 否   | 预演模式（不实际删除），默认 false                        |

## 注意事项

- `UNLINK` 是 Redis 4.0+ 的异步删除命令，不会阻塞主线程，适合删除大 key
- `batch_size` 和 `scan_interval_ms` 可根据线上负载调整，避免对 Redis 造成过大压力
- 分片集群模式会自动发现所有 master 节点并逐个扫描
- 建议在业务低峰期执行删除操作
- 执行前建议先使用 `dry_run: true` 预览影响范围
- `pattern` 不允许使用纯通配符（如 `*`、`**`、`*?*`），必须包含实际字符，支持前缀匹配 `aaa*` 和模糊匹配 `*aaa*`
