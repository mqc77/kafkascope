# Kafkascope v0.1.1

## English

Windows support is here.

- `kafkascope-v0.1.1-x86_64-pc-windows-msvc.zip` contains the GUI (`kafkascope.exe`) and CLI
  (`kafkascope-cli.exe`).
- Built with CMake + a vendored, statically linked OpenSSL; no separate OpenSSL installation is
  required on the target machine.
- New `windows-build` Cargo feature and a Windows CI job (build + CLI demo smoke test).
- macOS arm64 and Linux x86_64 archives remain available.
- The Windows binaries are unsigned; SmartScreen may show “Unknown publisher”. Choose
  **More info → Run anyway** after verifying the checksum.

## 简体中文

Windows 支持已加入。

- `kafkascope-v0.1.1-x86_64-pc-windows-msvc.zip` 包含 GUI（`kafkascope.exe`）与 CLI
  （`kafkascope-cli.exe`）。
- 使用 CMake + 静态内嵌 OpenSSL 构建，目标机器不需要单独安装 OpenSSL。
- 新增 `windows-build` Cargo feature 与 Windows CI job（编译 + CLI demo 冒烟测试）。
- macOS arm64 与 Linux x86_64 产物继续提供。
- Windows 二进制未签名，SmartScreen 可能提示“未知发布者”；校验 checksum 后选择
  **更多信息 → 仍要运行**。
