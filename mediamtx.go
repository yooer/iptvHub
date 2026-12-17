package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/crypto/ssh"
)

// MediaMTXNode 代表一个远程桌趣 IPTV 节点
type MediaMTXNode struct {
	Name        string `bson:"name" json:"name"`
	IP          string `bson:"ip" json:"ip"`
	SSHPort     string `bson:"ssh_port" json:"ssh_port"`
	SSHUser     string `bson:"ssh_user" json:"ssh_user"`
	SSHPass     string `bson:"ssh_pass" json:"ssh_pass"`
	APIPort     string `bson:"api_port" json:"api_port"` // 管理端口，默认 443
	APIUser     string `bson:"api_user" json:"api_user"`
	APIPass     string `bson:"api_pass" json:"api_pass"`
	HLSPort     string `bson:"hls_port" json:"hls_port"` // 输出端口，默认 5678
	RTSPPort    string `bson:"rtsp_port" json:"rtsp_port"`
	MetricsPort string `bson:"metrics_port" json:"metrics_port"`
	Status      int    `bson:"status" json:"status"` // 0: 未部署, 1: 部署中, 2: 在线, 3: 离线/异常
	Version     string `bson:"version" json:"version"`
	Channels    int    `bson:"channels" json:"channels"`
}

var installLogs sync.Map // map[string]chan string

func findLocalServerPkg() (string, error) {
	candidates := []string{}
	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		candidates = append(candidates,
			filepath.Join(dir, "pkg", "server"),
			filepath.Join(dir, "server"),
		)
	}
	candidates = append(candidates,
		"/opt/iptvhub/pkg/server",
		"pkg/server",
	)
	for _, p := range candidates {
		if st, err := os.Stat(p); err == nil && !st.IsDir() && st.Size() > 1024*1024 {
			return p, nil
		}
	}
	return "", fmt.Errorf("未找到本地桌趣 IPTV 安装包 (pkg/server)")
}

func probeZhuoQuNode(n *MediaMTXNode) {
	if n.Status == 1 {
		return
	}
	port := strings.TrimSpace(n.HLSPort)
	if port == "" {
		port = "5678"
	}
	cl := &http.Client{Timeout: 1500 * time.Millisecond}
	resp, err := cl.Get(fmt.Sprintf("http://%s:%s/discover", n.IP, port))
	if err != nil {
		if n.Status == 2 {
			n.Status = 3
		}
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		n.Status = 3
		return
	}
	var info struct {
		Version  string `json:"version"`
		Channels int    `json:"channels"`
	}
	if json.NewDecoder(resp.Body).Decode(&info) == nil {
		n.Status = 2
		if info.Version != "" {
			n.Version = info.Version
		}
		n.Channels = info.Channels
	}
}

// RegisterMediaMTXRoutes 注册桌趣 IPTV 节点集群管理路由
func RegisterMediaMTXRoutes(biz *gin.RouterGroup) {

	// 1. 节点列表获取（实时探测 /discover）
	biz.GET("/mtx-nodes", func(c *gin.Context) {
		list := dbListMtxNodes()
		var wg sync.WaitGroup
		for i := range list {
			if list[i].SSHPass != "" {
				list[i].SSHPass = "******"
			}
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				probeZhuoQuNode(&list[idx])
			}(i)
		}
		wg.Wait()
		c.JSON(200, list)
	})

	// 2. 节点保存/更新
	biz.POST("/mtx-nodes", func(c *gin.Context) {
		var n MediaMTXNode
		if err := c.ShouldBindJSON(&n); err != nil {
			c.JSON(200, gin.H{"status": false, "msg": "参数错误"})
			return
		}
		if n.SSHPort == "" {
			n.SSHPort = "22"
		}
		if n.SSHUser == "" {
			n.SSHUser = "root"
		}
		if n.HLSPort == "" {
			n.HLSPort = "5678"
		}
		if n.APIPort == "" {
			n.APIPort = "443"
		}
		if n.SSHPass == "******" {
			if old, ok := dbFindMtxNode(n.IP); ok {
				n.SSHPass = old.SSHPass
			}
		}
		if err := dbUpsertMtxNode(n); err != nil {
			c.JSON(200, gin.H{"status": false, "msg": "保存失败"})
		} else {
			c.JSON(200, gin.H{"status": true})
		}
	})

	// 3. 节点删除
	biz.DELETE("/mtx-nodes", func(c *gin.Context) {
		ip := c.Query("ip")
		if err := dbDeleteMtxNode(ip); err != nil {
			c.JSON(200, gin.H{"status": false, "msg": "删除失败"})
		} else {
			c.JSON(200, gin.H{"status": true})
		}
	})

	// 4. 本地包一键部署（直接通过 SSH 上传内置 server 二进制，不走远程拉取）
	biz.POST("/mtx-install", func(c *gin.Context) {
		ip := c.Query("ip")
		n, ok := dbFindMtxNode(ip)
		if !ok {
			c.JSON(404, gin.H{"status": false, "msg": "找不到节点"})
			return
		}
		pkgPath, err := findLocalServerPkg()
		if err != nil {
			c.JSON(500, gin.H{"status": false, "msg": err.Error()})
			return
		}

		go func() {
			dbSetMtxStatus(ip, 1, "")
			ch := make(chan string, 128)
			installLogs.Store(ip, ch)
			defer installLogs.Delete(ip)
			defer close(ch)

			logToFE := func(msg string) {
				select {
				case ch <- msg:
				default:
				}
			}

			sshPort := n.SSHPort
			if sshPort == "" {
				sshPort = "22"
			}
			host := fmt.Sprintf("%s:%s", n.IP, sshPort)
			hlsPort := n.HLSPort
			if hlsPort == "" {
				hlsPort = "5678"
			}
			adminPort := n.APIPort
			if adminPort == "" {
				adminPort = "443"
			}

			runCmd := func(title, cmd string) error {
				logToFE(fmt.Sprintf(">>> %s...\n", title))
				out, err := runSSHCommand(host, n.SSHUser, n.SSHPass, cmd)
				if out != "" {
					logToFE(out + "\n")
				}
				if err != nil {
					logToFE(fmt.Sprintf("!!! 失败: %v\n", err))
				}
				return err
			}

			logToFE(fmt.Sprintf("==> 开始部署桌趣 IPTV 节点 %s (%s)\n", n.Name, n.IP))
			logToFE(fmt.Sprintf("==> 使用本地安装包: %s\n", pkgPath))

			prepCmd := "mkdir -p /home/ZhuoQu/IPTV/data /home/ZhuoQu/IPTV/cache /home/ZhuoQu/IPTV/ffmpeg && " +
				"if ! command -v ffmpeg >/dev/null 2>&1; then " +
				"  if command -v apt-get >/dev/null 2>&1; then DEBIAN_FRONTEND=noninteractive apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq ffmpeg curl ca-certificates; " +
				"  elif command -v yum >/dev/null 2>&1; then yum install -y -q ffmpeg curl ca-certificates; fi; " +
				"fi"
			if err := runCmd("初始化目录与基础依赖 (ffmpeg)", prepCmd); err != nil {
				dbSetMtxStatus(ip, 3, "")
				return
			}

			_ = runCmd("停止旧服务 (若存在)", "systemctl stop iptv-server 2>/dev/null || true")

			logToFE(">>> 正在通过 SSH 上传桌趣 IPTV 主程序...\n")
			if err := uploadFileViaSSH(host, n.SSHUser, n.SSHPass, pkgPath, "/home/ZhuoQu/IPTV/server"); err != nil {
				logToFE(fmt.Sprintf("!!! 上传主程序失败: %v\n", err))
				dbSetMtxStatus(ip, 3, "")
				return
			}
			logToFE("==> 主程序上传完成 (/home/ZhuoQu/IPTV/server)\n")

			svcScript := fmt.Sprintf(`chmod +x /home/ZhuoQu/IPTV/server
cat >/etc/systemd/system/iptv-server.service <<'EOF'
[Unit]
Description=Standalone IPTV Server
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/home/ZhuoQu/IPTV
ExecStart=/home/ZhuoQu/IPTV/server -db /home/ZhuoQu/IPTV/data/iptv.db -data /home/ZhuoQu/IPTV/cache -ffdir /home/ZhuoQu/IPTV/ffmpeg -tls-dir /home/ZhuoQu/IPTV/data/tls -admin :%s
Restart=always
RestartSec=3
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
EOF

cat >/usr/local/bin/iptvctl <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
SVC="iptv-server"
case "${1:-status}" in
  start)   systemctl start "$SVC" && echo "IPTV 服务已启动" ;;
  stop)    systemctl stop "$SVC" && echo "IPTV 服务已停止" ;;
  restart) systemctl restart "$SVC" && echo "IPTV 服务已重启" ;;
  status)  systemctl status "$SVC" --no-pager ;;
  logs)    journalctl -u "$SVC" -n 80 -f --no-pager ;;
  *) echo "用法: iptvctl {start|stop|restart|status|logs}"; exit 1 ;;
esac
EOF
chmod +x /usr/local/bin/iptvctl`, adminPort)

			if err := runCmd("写入 systemd 服务与 iptvctl", svcScript); err != nil {
				dbSetMtxStatus(ip, 3, "")
				return
			}

			fwCmd := fmt.Sprintf(`if command -v ufw >/dev/null 2>&1; then
  ufw allow 80/tcp >/dev/null 2>&1 || true
  ufw allow %s/tcp >/dev/null 2>&1 || true
  ufw allow %s/tcp >/dev/null 2>&1 || true
  ufw allow %s/udp >/dev/null 2>&1 || true
  ufw status | head -n 20 || true
elif command -v firewall-cmd >/dev/null 2>&1 && systemctl is-active --quiet firewalld; then
  firewall-cmd --permanent --add-port=80/tcp >/dev/null 2>&1 || true
  firewall-cmd --permanent --add-port=%s/tcp >/dev/null 2>&1 || true
  firewall-cmd --permanent --add-port=%s/tcp >/dev/null 2>&1 || true
  firewall-cmd --permanent --add-port=%s/udp >/dev/null 2>&1 || true
  firewall-cmd --reload >/dev/null 2>&1 || true
else
  echo "未检测到 ufw/firewalld，跳过防火墙配置"
fi`, adminPort, hlsPort, hlsPort, adminPort, hlsPort, hlsPort)
			_ = runCmd(fmt.Sprintf("放行防火墙端口 (80, %s, %s/tcp+udp)", adminPort, hlsPort), fwCmd)

			if err := runCmd("启动 iptv-server 服务", "systemctl daemon-reload && systemctl enable --now iptv-server && sleep 2 && systemctl is-active iptv-server"); err != nil {
				dbSetMtxStatus(ip, 3, "")
				return
			}

			logToFE("\n>>> 部署成功！服务已在目标服务器启动。\n")
			dbSetMtxStatus(ip, 2, "standalone")
			time.Sleep(1 * time.Second)
		}()

		c.JSON(200, gin.H{"status": true, "msg": "本地包部署任务已启动"})
	})

	// 5. 获取实时部署日志 (SSE)
	biz.GET("/mtx-install-logs", func(c *gin.Context) {
		ip := c.Query("ip")
		val, ok := installLogs.Load(ip)
		if !ok {
			c.String(404, "No active install log")
			return
		}
		ch := val.(chan string)
		c.Header("Content-Type", "text/event-stream")
		c.Header("Cache-Control", "no-cache")
		c.Header("Connection", "keep-alive")
		c.Stream(func(w io.Writer) bool {
			if msg, ok := <-ch; ok {
				c.SSEvent("message", msg)
				return true
			}
			return false
		})
	})

	// 6. 节点启停控制 (iptvctl)
	biz.POST("/mtx-control", func(c *gin.Context) {
		ip, action := c.Query("ip"), c.Query("action")
		n, ok := dbFindMtxNode(ip)
		if !ok {
			c.JSON(404, gin.H{"status": false, "msg": "节点不存在"})
			return
		}
		sshPort := n.SSHPort
		if sshPort == "" {
			sshPort = "22"
		}
		host := fmt.Sprintf("%s:%s", n.IP, sshPort)

		var cmd string
		switch action {
		case "start":
			cmd = "systemctl start iptv-server"
		case "restart":
			cmd = "systemctl restart iptv-server"
		case "stop":
			cmd = "systemctl stop iptv-server"
		default:
			c.JSON(400, gin.H{"status": false, "msg": "不支持的操作"})
			return
		}
		if out, err := runSSHCommand(host, n.SSHUser, n.SSHPass, cmd); err != nil {
			c.JSON(200, gin.H{"status": false, "msg": fmt.Sprintf("操作失败: %v %s", err, out)})
			return
		}
		if action == "stop" {
			dbSetMtxStatus(ip, 3, "")
		} else {
			dbSetMtxStatus(ip, 2, "")
		}
		c.JSON(200, gin.H{"status": true})
	})
}

func sshDial(host, user, pass string) (*ssh.Client, error) {
	cfg := &ssh.ClientConfig{
		User:            user,
		Auth:            []ssh.AuthMethod{ssh.Password(pass)},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         10 * time.Second,
	}
	return ssh.Dial("tcp", host, cfg)
}

func runSSHCommand(host, user, pass, cmd string) (string, error) {
	client, err := sshDial(host, user, pass)
	if err != nil {
		return "", err
	}
	defer client.Close()

	session, err := client.NewSession()
	if err != nil {
		return "", err
	}
	defer session.Close()

	var buf bytes.Buffer
	session.Stdout = &buf
	session.Stderr = &buf
	err = session.Run(cmd)
	return buf.String(), err
}

func uploadFileViaSSH(host, user, pass, localPath, remotePath string) error {
	f, err := os.Open(localPath)
	if err != nil {
		return err
	}
	defer f.Close()

	client, err := sshDial(host, user, pass)
	if err != nil {
		return err
	}
	defer client.Close()

	session, err := client.NewSession()
	if err != nil {
		return err
	}
	defer session.Close()

	session.Stdin = f
	tmpPath := remotePath + ".tmp"
	return session.Run(fmt.Sprintf("cat > %s && chmod +x %s && mv -f %s %s", tmpPath, tmpPath, tmpPath, remotePath))
}
