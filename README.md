# colab-rs

这是 [MurphyLo/colab-cli](https://github.com/MurphyLo/colab-cli) 的 Rust 实现。可管理 Google Colab runtime、执行 Jupyter 代码、打开终端、转发端口，以及在本地、runtime 和 Google Drive 之间传输文件。

本项目安装为 `colab-rs`，可以和提供 `colab` 命令的 CLI 并存。

## 构建

安装 Rust 后，在仓库根目录运行：

~~~sh
cargo build --release --locked
cargo install --path . --locked
colab-rs --help
~~~

Windows 的构建产物为 `target/release/colab-rs.exe`。Linux 和 macOS 的产物为 `target/release/colab-rs`。

## 登录

配置有相应权限的 Google OAuth 客户端，再运行登录命令。登录使用浏览器和本地回调。

| 功能 | 环境变量 | 命令 |
| --- | --- | --- |
| Colab | COLAB_CLIENT_ID、COLAB_CLIENT_SECRET | `colab-rs auth login` |
| Google Drive | COLAB_DRIVE_CLIENT_ID、COLAB_DRIVE_CLIENT_SECRET | `colab-rs drive login` |
| runtime 内的 Drive 挂载 | COLAB_DRIVEFS_CLIENT_ID、COLAB_DRIVEFS_CLIENT_SECRET | `colab-rs drive-mount login` |

OAuth 客户端凭据由环境变量提供。COLAB_AUTH_TIMEOUT_SECONDS 默认为 300。带 --json 的登录会输出包含授权地址的 auth_required 事件，后台等待回调。完成浏览器授权后可用相应的 status --json 命令确认。

通过 COLAB_PROFILE 按进程选择账户。profile 名称会转为小写，邮箱形式的 profile 会检查授权账户是否匹配。`colab-rs auth list` 显示本地 profile 列表。状态默认保存在 `~/.config/colab-cli`，可用 COLAB_CONFIG_DIR 指定位置。已有的 auth.json、servers.json 和 Drive 授权文件可沿用。Rust 版的后台任务日志和会话记录使用独立文件。

## 常用命令

~~~sh
colab-rs runtime available
colab-rs runtime create --accelerator T4 --note "model experiment"
colab-rs runtime list --json
colab-rs runtime resources
colab-rs usage

colab-rs exec "print('hello')"
colab-rs exec --file script.py --background
colab-rs exec list
colab-rs exec attach 1 --tail 20
colab-rs exec send 1 --interrupt

colab-rs shell --background
colab-rs shell attach 1
colab-rs shell send 1 --data 'ls -lh\n'

colab-rs fs upload ./data.csv
colab-rs fs download content/results.json --output ./results.json
colab-rs pf create 18080:8080
colab-rs pf list
colab-rs pf close --all
~~~

除另有指定，命令使用当前 profile 最近创建的 runtime。可用 --endpoint 明确选择。交互式 Shell 中按 Ctrl+\ 断开本地终端，远端会话继续运行。端口转发支持 HTTP、WebSocket 和 --tls，默认绑定 127.0.0.1。自签名证书保存在配置目录的 rust-forward-tls.crt。

Python 任务用远端日志找回断线期间的输出。后台执行支持通过 exec attach 接续，恢复时沿用原请求 ID。exec 和 shell 按终端流输出。其他命令可用 --json 获取结构化结果。

runtime 文件传输在 20 MiB 内使用单次请求，20–500 MiB 使用分块传输。更大的文件可经 Google Drive 传输。Drive 上传支持 MD5 去重和断点续传，下载支持断点续传和校验。运行 `colab-rs drive-mount` 可在 runtime 的 /content/drive 挂载已授权的 Drive。

## Kaggle

将 COLAB_KAGGLE_URL 设为正在运行的 Kaggle notebook 提供的 Jupyter URL，可运行前台 exec、20 MiB 内的 fs upload/download、前台 pf create，以及 runtime list/resources/restart。URL 内含会话令牌，应保存在环境变量中。

## 测试

~~~sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
~~~

本地模拟测试覆盖 OAuth 回调、runtime 分配和释放、Jupyter 断线恢复、文件传输、Drive 下载续传与校验，以及 HTTP、WebSocket 和 TLS 转发。测试不消费云端计算配额。
