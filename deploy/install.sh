#!/usr/bin/env bash
set -euo pipefail

REPO="yooer/iptvHub"
INSTALL_DIR="/opt/iptvhub"
BIN_PATH="${INSTALL_DIR}/iptvhub"
CTL_PATH="/usr/local/bin/iptvhubctl"
SVC_PATH="/etc/systemd/system/iptvhub.service"
PORT="${IPTVHUB_PORT:-8081}"
MIRROR="https://gh.tool.do"

ARCH_RAW="$(uname -m)"
case "$ARCH_RAW" in
  x86_64|amd64) ARCH="amd64" ;;
  aarch64|arm64) ARCH="arm64" ;;
  *) echo "不支持的架构: $ARCH_RAW"; exit 1 ;;
esac

echo "==> 安装基础依赖 (curl, ca-certificates)..."
if command -v apt-get >/dev/null 2>&1; then
  DEBIAN_FRONTEND=noninteractive apt-get update -qq
  DEBIAN_FRONTEND=noninteractive apt-get install -y -qq curl ca-certificates
elif command -v yum >/dev/null 2>&1; then
  yum install -y -q curl ca-certificates
fi

mkdir -p "$INSTALL_DIR/pkg"

DL_URL="${MIRROR}/https://github.com/${REPO}/releases/latest/download/iptvhub-linux-${ARCH}"
RAW_BIN_URL="https://raw.gh.tool.do/${REPO}/main/iptv"
PKG_URL="https://raw.gh.tool.do/${REPO}/main/pkg/server"

echo "==> 下载 iptvHub (${ARCH})..."
TMP_BIN="${BIN_PATH}.tmp"
if ! curl -fsSL "$DL_URL" -o "$TMP_BIN" 2>/dev/null; then
  if [ "$ARCH" = "amd64" ] && curl -fsSL "$RAW_BIN_URL" -o "$TMP_BIN" 2>/dev/null; then
    echo "==> 已从仓库预编译二进制获取"
  else
    echo "下载失败，请检查网络或确认仓库已发布 linux-${ARCH} 二进制"; exit 1
  fi
fi

chmod +x "$TMP_BIN"
if systemctl is-active --quiet iptvhub 2>/dev/null; then
  systemctl stop iptvhub
fi
mv -f "$TMP_BIN" "$BIN_PATH"

if [ "$ARCH" = "amd64" ]; then
  echo "==> 下载内置桌趣 IPTV 节点包 (pkg/server)..."
  curl -fsSL "$PKG_URL" -o "${INSTALL_DIR}/pkg/server" && chmod +x "${INSTALL_DIR}/pkg/server" || true
fi

cat >"$SVC_PATH" <<EOF
[Unit]
Description=IPTV Hub Scheduler Service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${INSTALL_DIR}
ExecStart=${BIN_PATH} --port ${PORT} --cmd run
Restart=always
RestartSec=3
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
EOF

cat >"$CTL_PATH" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
SVC="iptvhub"
case "${1:-status}" in
  start)   systemctl start "$SVC" && echo "iptvHub 已启动" ;;
  stop)    systemctl stop "$SVC" && echo "iptvHub 已停止" ;;
  restart) systemctl restart "$SVC" && echo "iptvHub 已重启" ;;
  status)  systemctl status "$SVC" --no-pager ;;
  logs)    journalctl -u "$SVC" -n 80 -f --no-pager ;;
  upgrade) curl -fsSL "https://raw.gh.tool.do/yooer/iptvHub/main/deploy/install.sh?t=$(date +%s)" | bash ;;
  *) echo "用法: iptvhubctl {start|stop|restart|status|logs|upgrade}"; exit 1 ;;
esac
EOF
chmod +x "$CTL_PATH"

systemctl daemon-reload
systemctl enable --now iptvhub
echo "==> 部署完成！监听端口: ${PORT}，管理命令: iptvhubctl {start|stop|restart|status|logs|upgrade}"
