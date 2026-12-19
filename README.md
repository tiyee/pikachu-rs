# pikachu-rs

从 MySQL 的 ROW binlog 读取已提交的行变更，按表名和事件类型向 HTTP(S) webhook 发送 JSON。使用 `mysql-replication 3.0.1` 订阅 binlog，由 `mysql-canal 3.0.1` 解码 MINIMAL 行镜像。首次启动和每次重启都从 MySQL 当时的提交位置开始，停机期间的数据导入会跳过。

## 准备 MySQL

在启动消费者前创建要监听的表，并为上游配置如下参数。已建立的写入连接也要使用 ROW 和 MINIMAL，修改全局值后请重新连接写入客户端。后两个选项用于支持它们的 MySQL 版本。

```ini
[mysqld]
server-id=1
log-bin=binlog
binlog-format=ROW
binlog-row-image=MINIMAL
binlog-transaction-compression=OFF
binlog-row-value-options=
```

订阅表须使用 InnoDB 和单列主键。支持的主键有整数、DECIMAL 及受支持字符集的 CHAR/VARCHAR。每个消费者需要唯一、非零且与上游不同的 `server_id`。示例监听 `app.users`。请将下方账号来源地址替换成 MySQL 实际看到的客户端地址。

```sql
CREATE USER 'cdc'@'10.0.0.21' IDENTIFIED BY 'replace-me';
GRANT SELECT ON app.* TO 'cdc'@'10.0.0.21';
GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO 'cdc'@'10.0.0.21';
```

每次启动都会通过短暂的全局读锁同时获取表结构与当前提交位点，因此需要 `RELOAD`，并可能短暂阻塞写入。遇到 DDL、失效的复制连接或无法解码的事件时进程报错退出。Compose 的 `unless-stopped` 策略会在异常退出后重启服务，重启同样从新的当前位置开始。安排表结构变更或批量导入时，可先停止消费者，操作完成后再启动；这段时间的所有变更都会跳过。

本版使用 `mysql-canal` 的默认适配器，覆盖 MySQL 5.7、8.0–8.4、9.0、9.7 和 **26.10**。普通 InnoDB 保存点事务提交后，只投递最终保留的行。若源库在 binlog 中保留了显式 `ROLLBACK TO` 语句，消费者仍会在交付该事务前退出。各依赖版本的验证范围见[实测版本与操作矩阵](docs/mysql-compatibility.md)和[保存点问题记录](docs/mysql-canal-issues.md)。

## Docker 部署

在项目根目录执行。示例 Compose 连接已有的 MySQL 和 webhook 接收服务。如果两者都在宿主机上，可通过 `host.docker.internal` 访问；两个服务都需要监听容器可达的地址。使用远端服务时，换成实际域名和端口。

```sh
cp config-example.yaml config.yaml
cp tasks-example.yaml tasks.yaml
export MYSQL_URL='mysql://cdc:replace-me@host.docker.internal:3306'
# 按实际情况编辑 config.yaml 中的数据库名、server_id、callback_host 以及 tasks.yaml。
docker compose build
docker compose run --rm pikachu validate
docker compose run --rm pikachu check
docker compose up -d
curl -fsS http://127.0.0.1:8080/health
docker compose logs -f pikachu
```

`validate` 检查配置和任务，`check` 连接 MySQL 检查上游配置和表结构。复制开始后 `/health` 返回 200。通过 `/metrics-json` 可查看此次运行的成功数 `events_succeeded`、最终失败数 `events_failed`、重试数 `webhook_retries` 和正在投递的任务数 `in_flight`。Compose 默认只在宿主机回环地址公开这些端点。

镜像通过 Rust 1.99.1 与 Alpine 构建静态 musl 二进制，运行层使用 `scratch`、公共 CA 和 UID/GID 10001。容器从只读挂载读取两个 YAML，MySQL 凭据经环境变量传入，密码中的 URL 特殊字符需百分号编码。需要 MySQL TLS 时，在 `database.tls_ca` 填写 CA 证书路径，并将证书只读挂载到容器内的相应位置。启用绑定挂载时，请确保 UID/GID 10001 可读取配置及 CA 文件。例如在 Linux 上，可通过 `chgrp 10001` 为这些文件设置组，再通过 `chmod 0640` 赋予组读权限。

### 导入数据时跳过回调

在同一 Compose 目录执行下列步骤。如果有其他消费者订阅同一数据源，也应先将它们停下。暂停需要投递的业务写入，等所有导入事务提交后再启动；健康端点就绪后可恢复业务写入。

```sh
# 请替换下方 mysql 导入命令。每一步成功后才会执行下一步。
docker compose stop pikachu && \
  mysql -h mysql.internal -u importer -p app < import.sql && \
  docker compose start pikachu && \
  curl --retry 25 --retry-delay 2 --retry-all-errors -fsS http://127.0.0.1:8080/health
```

消费者以启动时的位置为界。导入事务若在取得起点后才提交，其中匹配的变更仍会触发回调。

### 从 GitHub 镜像仓库部署

版本发布后，Linux/amd64 主机可以直接拉取镜像。按上文准备好两个 YAML 和 `MYSQL_URL`，在 Compose 目录为 `PIKACHU_IMAGE` 指定版本号即可启动：

```sh
export PIKACHU_IMAGE=ghcr.io/tiyee/pikachu-rs:v3.0.1
docker compose up -d --no-build --pull always pikachu
curl -fsS http://127.0.0.1:8080/health
```

GHCR 首次创建的包默认为私有。私有包需要先以有读取权限的账号登录 `ghcr.io`；需要匿名拉取时，可在包的设置中将可见性改为 Public。[GitHub Container Registry 文档](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)

### 发布新版本

将源码和工作流提交到 GitHub 后，在要发布的提交上推送与 `Cargo.toml` 中版本对应的 Git 标签。例如发布 `3.0.1`：

```sh
git tag v3.0.1
git push origin v3.0.1
```

在 GitHub 的 **Releases** 页面选择该标签，点击 **Publish release** 触发[发布工作流](.github/workflows/release.yml)。仅推送标签或保存草稿不会触发发布。工作流使用 Release 对应的 Git 标签作为镜像版本，格式为 `v主版本.次版本.补丁版本`，三个版本段均须为十进制数字。

发布工作流先调用 [CI 工作流](.github/workflows/ci.yml) 运行 Rust 测试，再构建 Linux/amd64 镜像，校验镜像版本和配置，并运行 MySQL 8.4 冒烟测试和 MySQL 26.10 实库用例。日常开发时，可在 GitHub Actions 的 CI 工作流中选择 **Run workflow** 手动运行 Rust 测试。

测试通过后，发布任务将同一镜像推送到 GHCR，使用完整 Git 标签并更新 `latest`。例如，发布 `v3.0.1` 会推送 `ghcr.io/tiyee/pikachu-rs:v3.0.1` 和 `ghcr.io/tiyee/pikachu-rs:latest`。只有推送任务申请 `packages: write` 权限。离线部署可下载同次运行的 `pikachu-rs-linux-amd64` 构件。

### 离线部署

也可以在构建机上导出镜像：

```sh
docker build -t pikachu-rs:local .
docker run --rm pikachu-rs:local --version
docker save -o pikachu-rs.tar pikachu-rs:local
```

在目标机上准备好两个 YAML、`docker-compose.yml` 和 `MYSQL_URL`，加载后即可离线启动。将 `PIKACHU_IMAGE` 设为归档内的标签 `pikachu-rs:local`（Compose 默认值）。

```sh
docker load -i pikachu-rs.tar
PIKACHU_IMAGE=pikachu-rs:local docker compose up -d --no-build --pull never
```

加载本次发布的归档后，可给本地镜像加上版本标签，便于保留多个版本：

```sh
docker tag pikachu-rs:local pikachu-rs:v3.0.1
PIKACHU_IMAGE=pikachu-rs:v3.0.1 docker compose up -d --no-build --pull never
```

## 从源码运行

```sh
cargo build --locked --release
cp config-example.yaml config.yaml
cp tasks-example.yaml tasks.yaml
export MYSQL_URL='mysql://cdc:replace-me@127.0.0.1:3306'
# 本机回调服务示例地址为 http://127.0.0.1:3000，请同步修改 config.yaml 的 callback_host。
./target/release/pikachu-rs validate
./target/release/pikachu-rs check
./target/release/pikachu-rs
```

命令行可通过 `--config`、`--tasks` 指定文件。这两个路径也可由 `CONFIG_PATH`、`TASKS_PATH` 设置，命令行优先，默认读取当前目录的 `config.yaml` 和 `tasks.yaml`。日志直接输出到容器日志流。

从 Go 版本迁移时可沿用原有 `tasks.yaml`。请以本项目的示例重新生成主配置，将数据库连接改为 `database.url_env` 指定的环境变量。加载器会拒绝主配置中遗留的 `log`、`monitor` 等未知字段。

## 任务与投递

[示例主配置](config-example.yaml) 控制数据库、并发、队列、重试及健康端口。[示例任务](tasks-example.yaml) 中每项有唯一的 `task_id`，可订阅同一表的不同操作，也可将同一事件发往多个接收方。以 `/` 开头的回调路径拼接到 `callback_host`，绝对 HTTP(S) URL 直接使用。

每条匹配的行变更发送一次 JSON POST。例如将 `app.users` 中主键为 1 的用户昵称设为 SQL NULL：

```json
{
  "event": "update",
  "table": "users",
  "primary_id": 1,
  "old_data": {"id": 1},
  "new_data": {"nickname": null},
  "timestamp": "2026-11-06T12:00:00Z"
}
```

- `timestamp` 是应用处理该行的时间。INSERT / DELETE 使用 `data`，UPDATE 使用 `old_data` 和 `new_data`。只包含对应 binlog 镜像记录的列。示例中的 `nickname: null` 表示显式清空，缺失的列应保留原值。
- 修改主键时，`primary_id` 为新的主键值，旧主键保留在 `old_data` 中。
- 整数为 JSON 数字，DECIMAL 为保留小数位的字符串。UTF-8、ASCII、latin1 文本输出字符串；二进制列、时间类型和 MySQL 二进制 JSON 等沿用 Canal 的编码字节数组。
- 事务提交后才投递，回滚的变更会跳过。多个 worker 并发投递时，同一事务内或跨事务的回调到达顺序都可能变化。需要按序调用时设置 `dispatcher.worker_count: 1`。
- HTTP 2xx 为成功；超时、3xx 及其他失败状态按配置重试。每次尝试都会携带相同的 `Idempotency-Key`，接收方可用它去重。耗尽 `max_retries` 后记录失败并继续处理。每次重启从新起点消费，未送达的回调不会跨进程补发。
- `dispatcher.queue_size` 限制等待队列中的任务数量，队列满时等待。大事务另受 `database.max_transaction_bytes` 限制。
- `database.read_timeout` 以整秒配置，须大于复制心跳周期 30 秒。收到 SIGTERM / SIGINT 时停止读取，并在 `dispatcher.shutdown_timeout`（默认 40 秒）内等待当前投递结束。Compose 预留 2 分钟的停止宽限期。

## 验证

`cargo test --locked` 运行本地测试。发布工作流使用待发布镜像运行 MySQL 8.4 的 HTTP 重试冒烟测试和 26.10 的 CDC 操作与边界测试。实库复测命令和逐版本结果见[兼容性报告](docs/mysql-compatibility.md)。

如需本地运行相同的端到端用例，准备一个允许创建临时库的独占 MySQL 测试实例，按上文配置 MINIMAL。测试通过 `SMOKE_MYSQL` 指定的客户端执行 SQL，通过 `MYSQL_URL` 建立复制连接，结束时删除测试创建的库。

```sh
cargo build --locked
export MYSQL_PWD='test-password'
export MYSQL_URL='mysql://root:test-password@127.0.0.1:3306'
export SMOKE_MYSQL='mysql --protocol=tcp -h127.0.0.1 -uroot'
python3 tests/smoke.py
```
