package main

import (
	"context"
	"crypto/md5"
	"embed"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// ProcessInfo 用于 PID 文件记录和状态回显
type ProcessInfo struct {
	Pid     int       `json:"pid"`
	Port    string    `json:"port"`
	StartAt time.Time `json:"start_at"`
}

const AppVersion = "26.05.10.104335"

const NavbarTemplate = `
<div class="nav-links">
    <a href="/dash/api"      class="nav-link {{ACTIVE_API}}">接口代理</a>
    <a href="/dash/m3u8"     class="nav-link {{ACTIVE_M3U8}}">直播调度</a>
    <a href="/dash/menu"     class="nav-link {{ACTIVE_MENU}}">节目映射</a>
    <a href="/dash/mediamtx" class="nav-link {{ACTIVE_MEDIAMTX}}">节点管理</a>
    <a href="/dash/users"    class="nav-link {{ACTIVE_USERS}}">用户管理</a>
</div>`

//go:embed views/*.html
//go:embed static/*
var embeddedFS embed.FS

// --- 数据模型定义 ---

// APIBackend 代表一个代理后端节点
type APIBackend struct {
	Name   string `bson:"name" json:"name"`     // 节点名称
	IP     string `bson:"ip" json:"ip"`         // 后端地址 (URL)
	State  bool   `bson:"state" json:"state"`   // 是否在线状态
	Active bool   `bson:"active" json:"active"` // 是否为当前活动的代理节点
}

// M3u8Source 代表一个直播源服务器
type M3u8Source struct {
	Name   string `bson:"name" json:"name"`     // 源名称
	Type   string `bson:"type" json:"type"`     // 类型: mistserver / tenglong
	IP     string `bson:"ip" json:"ip"`         // 服务器 IP
	Port   string `bson:"port" json:"port"`     // 服务端口
	Active bool   `bson:"active" json:"active"` // 是否为当前活动的调度源
	Weight int    `bson:"weight" json:"weight"` // 权重 1-10
}

// MenuMapping 代表节目单 ID 到名称及新 IPTV 频道 ID 的映射
type MenuMapping struct {
	ID     string `bson:"id" json:"id"`           // 原始节目 ID（如 c1h）
	Name   string `bson:"name" json:"name"`       // 节目名称
	IptvID string `bson:"iptv_id" json:"iptv_id"` // 关联的新 IPTV 频道 ID（如 ch_822f911a）
	Sort   int    `bson:"sort" json:"sort"`       // 排序
	Active bool   `bson:"active" json:"active"`   // 开启状态
}

// Member 代表管理后台的用户
type Member struct {
	Mail     string `bson:"mail" json:"mail"`         // 邮箱 (登录账号)
	Password string `bson:"password" json:"password"` // MD5 加密后的密码
	Level    int    `bson:"level" json:"level"`       // 权限等级 (= 100 为有效)
	Name     string `bson:"name" json:"name"`         // 用户姓名
}

// Config 代表系统外部配置文件结构
type Config struct {
	Host     string `json:"host"`
	Port     string `json:"port"`
	User     string `json:"user"`
	Pass     string `json:"pass"`
	DBName   string `json:"dbname"`
	MongoURI string `json:"mongo_uri"`
}

// --- 全局变量与配置 ---

var (
	globalConfig Config
	dbConnected  bool
	dbPath       = "data/iptvhub.db"

	// 内存缓存
	cacheBackends  []APIBackend
	cacheSources   []M3u8Source
	cacheMenuMap   = make(map[string]string) // 小写 source_id -> 手动 iptv_id
	cacheMenuNames = make(map[string]string) // 小写 source_id -> 规范化频道名
	cacheLock      sync.RWMutex

	// 内存鉴权存储 (Session with TTL)
	sessions = make(map[string]SessionInfo) // key: dreamId, value: SessionInfo
	sessLock sync.RWMutex

	// 全局 HTTP 客户端 (带连接池，防止长周期运行产生大量 TIME_WAIT)
	httpClient *http.Client
)

// loadConfig 自动加载或生成当前目录下的 config.json
func loadConfig() {
	file, err := os.ReadFile("config.ini")
	if err != nil {
		// 默认配置
		globalConfig = Config{
			Host:   "127.0.0.1",
			Port:   "27017",
			User:   "",
			Pass:   "",
			DBName: "iptv_db",
		}
		if globalConfig.User == "" {
			globalConfig.MongoURI = fmt.Sprintf("mongodb://%s:%s/%s", globalConfig.Host, globalConfig.Port, globalConfig.DBName)
		} else {
			globalConfig.MongoURI = fmt.Sprintf("mongodb://%s:%s@%s:%s/%s", globalConfig.User, globalConfig.Pass, globalConfig.Host, globalConfig.Port, globalConfig.DBName)
		}

		data, _ := json.MarshalIndent(globalConfig, "", "  ")
		os.WriteFile("config.ini", data, 0644)
		log.Println("[配置] 已在当前目录生成默认 config.ini")
	} else {
		json.Unmarshal(file, &globalConfig)
		// 确保 URI 总是最新的
		if globalConfig.User == "" {
			globalConfig.MongoURI = fmt.Sprintf("mongodb://%s:%s/%s", globalConfig.Host, globalConfig.Port, globalConfig.DBName)
		} else {
			globalConfig.MongoURI = fmt.Sprintf("mongodb://%s:%s@%s:%s/%s", globalConfig.User, globalConfig.Pass, globalConfig.Host, globalConfig.Port, globalConfig.DBName)
		}
		log.Println("[配置] 成功加载 config.ini")
	}
}

// loadCache 从 SQLite 同步数据到内存缓存
func loadCache() {
	if sqlDB == nil {
		return
	}
	cacheLock.Lock()
	defer cacheLock.Unlock()

	cacheBackends = dbListAPIs()
	cacheSources = dbListSources()
	mlist := dbListMenus()
	nm := make(map[string]string, len(mlist))
	nn := make(map[string]string, len(mlist))
	for _, m := range mlist {
		k := strings.ToLower(strings.TrimSpace(m.ID))
		if k == "" {
			continue
		}
		if m.IptvID != "" {
			nm[k] = strings.TrimSpace(m.IptvID)
		}
		if m.Name != "" {
			nn[k] = normChannelName(m.Name)
		}
	}
	cacheMenuMap = nm
	cacheMenuNames = nn

	log.Printf("[缓存] 内存配置已同步 (代理节点: %d, 调度节点: %d, ID映射: %d)", len(cacheBackends), len(cacheSources), len(cacheMenuMap))
}

func initDB() {
	if err := initSQLite(dbPath); err != nil {
		log.Printf("[错误] SQLite 初始化失败: %v", err)
		dbConnected = false
	}
}

// passwd 对原始密码进行两次 MD5 加盐加密
func passwd(raw string) string {
	m1 := md5.Sum([]byte(raw))
	m2 := md5.Sum([]byte(raw + hex.EncodeToString(m1[:])))
	return hex.EncodeToString(m2[:])
}

// SessionInfo 带过期时间的 Session 数据
type SessionInfo struct {
	Mail     string
	ExpireAt time.Time
}

const sessionTTL = 24 * time.Hour // Session 有效期：1 天

// getValidSession 获取有效 session（检查过期）
func getValidSession(token string) (string, bool) {
	if token == "" {
		return "", false
	}
	sessLock.RLock()
	info, ok := sessions[token]
	sessLock.RUnlock()
	if !ok {
		return "", false
	}
	if time.Now().After(info.ExpireAt) {
		// 过期：删除
		sessLock.Lock()
		delete(sessions, token)
		sessLock.Unlock()
		return "", false
	}
	return info.Mail, true
}

// authMiddleware API 鉴权中间件：未登录返回 401 JSON
func authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		token := c.GetHeader("dreamId")
		if token == "" {
			token, _ = c.Cookie("dreamId")
		}
		mail, ok := getValidSession(token)
		if !ok {
			log.Printf("[鉴权失败] Token: %s", token)
			c.JSON(401, gin.H{"status": false, "msg": "认证已失效，请重新登录管理后台"})
			c.Abort()
			return
		}
		c.Set("userMail", mail)
		c.Next()
	}
}

// pageAuthMiddleware 页面鉴权中间件：未登录 302 跳转到登录页
func pageAuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		token := c.GetHeader("dreamId")
		if token == "" {
			token, _ = c.Cookie("dreamId")
		}
		mail, ok := getValidSession(token)
		if !ok {
			c.Redirect(302, "/dash/login")
			c.Abort()
			return
		}
		c.Set("userMail", mail)
		c.Next()
	}
}

// startSessionCleaner 启动后台 goroutine，每小时清理过期 Session
func startSessionCleaner() {
	go func() {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for range ticker.C {
			now := time.Now()
			sessLock.Lock()
			before := len(sessions)
			for token, info := range sessions {
				if now.After(info.ExpireAt) {
					delete(sessions, token)
				}
			}
			after := len(sessions)
			sessLock.Unlock()
			if before != after {
				log.Printf("[Session] 已清理 %d 个过期会话，当前剩余 %d 个", before-after, after)
			}
		}
	}()
}

func main() {
	cmd := flag.String("cmd", "run", "执行指令: start|stop|restart|status|help")
	port := flag.String("port", "8081", "监听端口")
	dbFlag := flag.String("db", "data/iptvhub.db", "SQLite 数据库路径")
	importMongo := flag.String("import-mongo", "", "一次性从 MongoDB URI 导入数据到 SQLite 后退出")
	flag.Parse()
	dbPath = *dbFlag

	if *importMongo != "" {
		if err := initSQLite(dbPath); err != nil {
			log.Fatalf("初始化 SQLite 失败: %v", err)
		}
		msg, err := importFromMongo(*importMongo, "cloud")
		if err != nil {
			log.Fatalf("MongoDB 导入失败: %v", err)
		}
		fmt.Println(msg)
		return
	}

	pidFile := "server.pid"

	switch *cmd {
	case "help":
		fmt.Printf("IPTV 调度管理中心 v%s\n", AppVersion)
		fmt.Printf("用法: %s --cmd [start|stop|restart|status|help] --port [8081]\n", os.Args[0])
		return
	case "status":
		data, err := os.ReadFile(pidFile)
		if err != nil {
			fmt.Println("状态: [已停止] (未发现运行记录)")
			return
		}
		var info ProcessInfo
		json.Unmarshal(data, &info)

		// 检查进程是否真实存活
		process, err := os.FindProcess(info.Pid)
		isAlive := err == nil
		if runtime.GOOS != "windows" && isAlive {
			// Unix 下 FindProcess 总是成功，需发送信号 0 探测
			err = process.Signal(syscall.Signal(0))
			isAlive = (err == nil)
		}

		if !isAlive {
			fmt.Printf("状态: [异常] (PID %d 已失效，但文件未清理)\n", info.Pid)
			return
		}

		fmt.Printf("--- 运营商级系统监控 (v%s) ---\n", AppVersion)
		fmt.Printf("进程状态: [运行中]\n")
		fmt.Printf("进程 PID: %d\n", info.Pid)
		fmt.Printf("监听端口: %s\n", info.Port)

		uptime := time.Since(info.StartAt).Round(time.Second)
		fmt.Printf("运行时间: %v (启动于 %s)\n", uptime, info.StartAt.Format("2006-01-02 15:04:05"))

		// 尝试通过本地 API 获取实时内存
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1%s/dash/status/sys", info.Port))
		if err == nil {
			defer resp.Body.Close()
			var sysInfo map[string]interface{}
			json.NewDecoder(resp.Body).Decode(&sysInfo)
			fmt.Printf("内存分配: %v MiB\n", sysInfo["alloc_mb"])
			fmt.Printf("系统占用: %v MiB\n", sysInfo["sys_mb"])
			fmt.Printf("协程总数: %v\n", sysInfo["goroutines"])
		} else {
			fmt.Println("内存信息: [无法获取] (服务可能繁忙或 API 受限)")
		}
		return
	case "stop":
		data, err := os.ReadFile(pidFile)
		if err != nil {
			fmt.Println("停止失败: 未发现运行中的 PID 文件")
			return
		}
		var info ProcessInfo
		if err := json.Unmarshal(data, &info); err != nil {
			// 兼容旧的纯文本 PID 格式
			pidStr := strings.TrimSpace(string(data))
			fmt.Sscanf(pidStr, "%d", &info.Pid)
		}
		if info.Pid == 0 {
			fmt.Println("无法解析 PID 记录")
			return
		}

		pidStr := fmt.Sprintf("%d", info.Pid)
		fmt.Printf("正在停止 PID %s ... ", pidStr)

		var stopCmd *exec.Cmd
		if runtime.GOOS == "windows" {
			stopCmd = exec.Command("taskkill", "/f", "/pid", pidStr)
		} else {
			stopCmd = exec.Command("kill", "-9", pidStr)
		}
		if err := stopCmd.Run(); err == nil {
			fmt.Println("成功")
			os.Remove(pidFile)
		} else {
			fmt.Printf("失败: %v\n", err)
		}
		return
	case "start":
		args := []string{"--cmd", "run", "--port", *port}
		binary, _ := os.Executable()
		startCmd := exec.Command(binary, args...)
		if err := startCmd.Start(); err != nil {
			fmt.Printf("后台启动失败: %v\n", err)
		} else {
			fmt.Printf("服务已在后台启动，端口: %s, PID: %d\n", *port, startCmd.Process.Pid)
		}
		return
	case "restart":
		// 简单执行 stop 和 start
		exec.Command(os.Args[0], "--cmd", "stop").Run()
		time.Sleep(1 * time.Second)
		args := []string{"--cmd", "start", "--port", *port}
		exec.Command(os.Args[0], args...).Run()
		fmt.Println("服务重启指令已发送")
		return
	}

	// 记录详细 PID 信息
	info := ProcessInfo{
		Pid:     os.Getpid(),
		Port:    ":" + *port,
		StartAt: time.Now(),
	}
	infoData, _ := json.MarshalIndent(info, "", "  ")
	os.WriteFile(pidFile, infoData, 0644)

	runServer(":" + *port)
}

func runServer(portStr string) {
	loadConfig()
	initDB()
	startSessionCleaner() // 启动 Session 过期清理后台任务
	startHealthMonitor()  // 启动调度节点与频道在线状态巡检

	// 初始化带连接池的全局 HTTP 客户端
	httpClient = &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        100,              // 最大空闲连接数
			IdleConnTimeout:     90 * time.Second, // 空闲连接超时时间
			MaxIdleConnsPerHost: 20,               // 每个 Host 的最大空闲连接
		},
		Timeout: 30 * time.Second, // 代理请求硬超时
	}

	gin.SetMode(gin.ReleaseMode)
	r := gin.Default()
	r.RemoveExtraSlash = true // 兼容 //api/ 等多斜杠请求路径
	r.Use(gin.Recovery()) // 运营商级鲁棒性：自动恢复 Panic

	// 全局 CORS 跨域配置
	r.Use(func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", c.GetHeader("Origin"))
		c.Writer.Header().Set("Access-Control-Allow-Credentials", "true")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "POST, GET, OPTIONS, DELETE")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, dreamId")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}
		c.Next()
	})

	// 静态文件服务：将嵌入的 static 目录映射到 /static 路由
	staticFS, _ := fs.Sub(embeddedFS, "static")
	r.StaticFS("/static", http.FS(staticFS))

	// --- 1. IPTV 调度业务逻辑 ---
	// 访问示例: /iptv/cctv1.m3u8 -> 重定向到活动的源服务器
	r.GET("/iptv/:filename", func(c *gin.Context) {
		filename := c.Param("filename")
		if !strings.HasSuffix(filename, ".m3u8") {
			c.Status(404)
			return
		}

		// 0. 前置检查：数据库未连接且缓存为空
		if !dbConnected && len(cacheSources) == 0 {
			c.String(503, "调度服务暂不可用 (数据库未连接)")
			return
		}

		// 1. 从内存缓存中获取活动的直播源
		cacheLock.RLock()
		var sources []M3u8Source
		for _, s := range cacheSources {
			if s.Active {
				sources = append(sources, s)
			}
		}
		cacheLock.RUnlock()

		if len(sources) == 0 {
			c.String(503, "当前内存中没有可用的直播源调度节点")
			return
		}

		// 权重随机选择一个直播源 (实现负载均衡)
		var source M3u8Source
		totalWeight := 0
		for _, s := range sources {
			w := s.Weight
			if w <= 0 {
				w = 1
			} // 确保权重至少为 1
			totalWeight += w
		}

		if totalWeight > 0 {
			rVal := rand.Intn(totalWeight)
			currSum := 0
			for _, s := range sources {
				w := s.Weight
				if w <= 0 {
					w = 1
				}
				currSum += w
				if rVal < currSum {
					source = s
					break
				}
			}
		} else {
			source = sources[0]
		}

		name := strings.TrimSuffix(filename, ".m3u8")
		redirectURL := pickDispatchURL(sources, source, name)
		if redirectURL == "" && !strings.EqualFold(name, "c1h") {
			// 所有节点均无该频道或离线时，兜底跳转到 c1h (CCTV-1)
			redirectURL = pickDispatchURL(sources, source, "c1h")
		}
		if redirectURL == "" {
			// 最终兜底（即使健康检查未通过仍按主权重节点返回）
			redirectURL = buildSourceURL(source, name)
		}

		// 保留原有的 URL 查询参数
		if c.Request.URL.RawQuery != "" {
			redirectURL += "?" + c.Request.URL.RawQuery
		}

		log.Printf("[IPTV 调度] %s -> %s", filename, redirectURL)
		c.Redirect(http.StatusFound, redirectURL)
	})

	// 将所有 /api/* 的请求反向代理到活动的后端节点 (从内存读取)
	r.Any("/api/*any", func(c *gin.Context) {
		// 0. 前置检查
		if !dbConnected && len(cacheBackends) == 0 {
			c.String(503, "API 代理服务暂不可用 (数据库未连接)")
			return
		}

		cacheLock.RLock()
		var backend APIBackend
		found := false
		for _, b := range cacheBackends {
			if b.Active && b.State {
				backend = b
				found = true
				break
			}
		}
		cacheLock.RUnlock()

		if !found {
			c.String(503, "API 代理未开启或无可用的活动节点")
			return
		}

		targetAddr := backend.IP
		// 清理可能存在的协议头，统一强制使用 http
		targetAddr = strings.TrimPrefix(targetAddr, "http://")
		targetAddr = strings.TrimPrefix(targetAddr, "https://")
		targetAddr = strings.TrimRight(targetAddr, "/")

		proxy := &httputil.ReverseProxy{
			Director: func(req *http.Request) {
				req.URL.Scheme = "http"
				req.URL.Host = targetAddr
				req.Host = targetAddr
				// 修复双斜杠问题：清理路径中的连续斜杠
				req.URL.Path = regexp.MustCompile(`/{2,}`).ReplaceAllString(req.URL.Path, "/")
				log.Printf("[API 代理] %s -> http://%s%s", c.Request.URL.RequestURI(), targetAddr, req.URL.Path)
			},
			Transport: httpClient.Transport, // 使用全局优化的连接池
		}
		proxy.ServeHTTP(c.Writer, c.Request)
	})

	// --- 3. 管理后台管理路由 ---
	dash := r.Group("/dash")
	{
		// 0. 系统内部监控 API (供 CLI 调用)
		dash.GET("/status/sys", func(c *gin.Context) {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			c.JSON(200, gin.H{
				"alloc_mb":   m.Alloc / 1024 / 1024,
				"sys_mb":     m.Sys / 1024 / 1024,
				"goroutines": runtime.NumGoroutine(),
			})
		})

		dash.POST("/setup", func(c *gin.Context) {
			// 如果数据库已连接，修改配置必须鉴权
			if dbConnected {
				token := c.GetHeader("dreamId")
				sessLock.RLock()
				_, ok := sessions[token]
				sessLock.RUnlock()
				if !ok {
					c.JSON(401, gin.H{"status": false, "msg": "未授权：数据库在线时修改配置需登录"})
					return
				}
			}

			var nc Config
			if err := c.ShouldBindJSON(&nc); err != nil {
				c.JSON(200, gin.H{"status": false, "msg": "参数格式错误"})
				return
			}

			// 如果密码为空，则保留原有的密码
			if nc.Pass == "" {
				nc.Pass = globalConfig.Pass
			}

			// 合成并保存
			if nc.User == "" {
				nc.MongoURI = fmt.Sprintf("mongodb://%s:%s/%s", nc.Host, nc.Port, nc.DBName)
			} else {
				nc.MongoURI = fmt.Sprintf("mongodb://%s:%s@%s:%s/%s", nc.User, nc.Pass, nc.Host, nc.Port, nc.DBName)
			}
			globalConfig = nc

			data, _ := json.MarshalIndent(globalConfig, "", "  ")
			os.WriteFile("config.ini", data, 0644)

			// 重新连接数据库
			initDB()

			// 清除所有 Session，要求用户重新登录
			sessLock.Lock()
			sessions = make(map[string]SessionInfo)
			sessLock.Unlock()

			c.JSON(200, gin.H{"status": dbConnected, "msg": "配置已保存，数据库已重新连接"})
		})

		// 1. 公开路由 (无需鉴权)
		dash.GET("/login", func(c *gin.Context) {
			renderTemplate(c, "views/login.html")
		})
		dash.GET("/setup-page", func(c *gin.Context) {
			// 数据库已正常连接 → 重定向到需要登录的系统设置页
			if dbConnected {
				c.Redirect(302, "/dash/system")
				return
			}
			// 数据库未连接 → 允许无认证访问初始化配置页
			renderTemplate(c, "views/setup.html")
		})

		// 获取当前配置信息 (脱敏版，用于 setup 页面回显)
		dash.GET("/config-info", func(c *gin.Context) {
			c.JSON(200, gin.H{
				"host":   globalConfig.Host,
				"port":   globalConfig.Port,
				"user":   globalConfig.User,
				"dbname": globalConfig.DBName,
			})
		})

		// 登录逻辑
		dash.POST("/login", func(c *gin.Context) {
			var d struct {
				Mail     string `json:"mail"`
				Password string `json:"password"`
			}
			if err := c.ShouldBindJSON(&d); err != nil {
				c.JSON(200, gin.H{"status": false, "msg": "请求数据格式错误"})
				return
			}
			if !dbConnected || sqlDB == nil {
				c.JSON(200, gin.H{"status": false, "msg": "数据库连接异常，请检查配置"})
				return
			}
			m, ok := dbFindMember(d.Mail)
			inputPass := passwd(d.Password)
			if !ok || m.Password != inputPass || m.Level != 100 {
				c.JSON(200, gin.H{"status": false, "msg": "账号、密码错误或权限不足"})
				return
			}
			id := uuid.New().String()
			sessLock.Lock()
			sessions[id] = SessionInfo{
				Mail:     d.Mail,
				ExpireAt: time.Now().Add(sessionTTL),
			}
			sessLock.Unlock()
			c.SetCookie("dreamId", id, 86400, "/", "", false, false)
			c.JSON(200, gin.H{"status": true, "token": id})
		})

		// 2. 页面路由组 (未登录 → 302 跳转登录页)
		pages := dash.Group("/")
		pages.Use(pageAuthMiddleware())
		{
			pages.GET("/", func(c *gin.Context) { c.Redirect(302, "/dash/api") })
			pages.GET("/api", func(c *gin.Context) {
				renderTemplate(c, "views/api.html")
			})
			pages.GET("/mediamtx", func(c *gin.Context) {
				renderTemplate(c, "views/mediamtx.html")
			})
			pages.GET("/m3u8", func(c *gin.Context) {
				renderTemplate(c, "views/m3u8.html")
			})
			pages.GET("/menu", func(c *gin.Context) {
				renderTemplate(c, "views/menu.html")
			})
			pages.GET("/system", func(c *gin.Context) {
				renderTemplate(c, "views/system.html")
			})
			pages.GET("/users", func(c *gin.Context) {
				renderTemplate(c, "views/users.html")
			})

			// 退出登录
			pages.GET("/logout", func(c *gin.Context) {
				token, _ := c.Cookie("dreamId")
				if token == "" {
					token = c.GetHeader("dreamId")
				}
				if token != "" {
					sessLock.Lock()
					delete(sessions, token)
					sessLock.Unlock()
				}
				// 清除 Cookie
				c.SetCookie("dreamId", "", -1, "/", "", false, false)
				c.Redirect(302, "/dash/login")
			})
		}

		// 3. API 路由组 (未登录 → 401 JSON)
		auth := dash.Group("/")
		auth.Use(authMiddleware())
		{

			// 状态接口
			auth.GET("/status", func(c *gin.Context) {
				c.JSON(200, gin.H{
					"db_connected": dbConnected,
					"config": gin.H{
						"host": globalConfig.Host, "port": globalConfig.Port,
						"user": globalConfig.User, "dbname": globalConfig.DBName,
					},
				})
			})

			// --- 数据操作 API 子组 ---
			biz := auth.Group("/biz")
			{
				// Ping 测试接口（真实系统 ping，Windows 强制 UTF-8 输出避免乱码）
				biz.GET("/ping", func(c *gin.Context) {
					target := c.Query("ip")
					if target == "" {
						c.JSON(400, gin.H{"status": false, "msg": "缺少目标 IP"})
						return
					}
					// 解析出纯 IP/域名（去掉 http(s):// 协议头和端口）
					// 预处理：去掉首尾空格
					cleanTarget := strings.TrimSpace(target)
					cleanTarget = strings.TrimPrefix(cleanTarget, "http://")
					cleanTarget = strings.TrimPrefix(cleanTarget, "https://")
					if idx := strings.Index(cleanTarget, ":"); idx != -1 {
						cleanTarget = cleanTarget[:idx]
					}
					if idx := strings.Index(cleanTarget, "/"); idx != -1 {
						cleanTarget = cleanTarget[:idx]
					}

					// 严格安全校验：只允许字母、数字、点、中划线
					re := regexp.MustCompile(`^[a-zA-Z0-9\.\-]+$`)
					if !re.MatchString(cleanTarget) {
						c.JSON(400, gin.H{"status": false, "msg": "非法目标地址"})
						return
					}

					var cmd *exec.Cmd
					ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
					defer cancel()

					if runtime.GOOS == "windows" {
						// 去掉引号，确保 Windows ping 能正确识别 IP
						pingCmd := fmt.Sprintf("chcp 65001 >nul 2>&1 && ping -n 5 %s", cleanTarget)
						cmd = exec.CommandContext(ctx, "cmd", "/c", pingCmd)
					} else {
						cmd = exec.CommandContext(ctx, "ping", "-c", "5", cleanTarget)
					}
					out, err := cmd.CombinedOutput()
					if err != nil && len(out) == 0 {
						c.JSON(200, gin.H{"status": true, "output": fmt.Sprintf("Ping %s 失败: %v", cleanTarget, err)})
						return
					}
					c.JSON(200, gin.H{"status": true, "output": string(out)})
				})

				// 接口代理
				biz.GET("/backends", func(c *gin.Context) {
					c.JSON(200, dbListAPIs())
				})
				biz.POST("/backends", func(c *gin.Context) {
					var b APIBackend
					c.ShouldBindJSON(&b)

					for _, ex := range dbListAPIs() {
						if ex.IP == b.IP && ex.Name != b.Name {
							c.JSON(200, gin.H{"status": false, "msg": fmt.Sprintf("IP 地址 %s 已被节点 [%s] 使用，不可重复", b.IP, ex.Name)})
							return
						}
					}

					_ = dbUpsertAPI(b)
					if b.Active {
						for _, ex := range dbListAPIs() {
							if ex.Name != b.Name && ex.Active {
								ex.Active = false
								_ = dbUpsertAPI(ex)
							}
						}
					}
					loadCache()
					c.JSON(200, gin.H{"status": true})
				})

				// --- 用户管理 API ---
				biz.GET("/users", func(c *gin.Context) {
					list := dbListMembers()
					for i := range list {
						list[i].Password = "******"
					}
					c.JSON(200, list)
				})

				biz.POST("/user-save", func(c *gin.Context) {
					var m struct {
						Mail     string `json:"mail"`
						Password string `json:"password"`
						Name     string `json:"name"`
						Level    int    `json:"level"`
					}
					if err := c.ShouldBindJSON(&m); err != nil {
						c.JSON(200, gin.H{"status": false, "msg": "参数错误"})
						return
					}
					existing, ok := dbFindMember(m.Mail)
					mem := Member{Mail: m.Mail, Name: m.Name, Level: m.Level}
					if ok {
						mem.Password = existing.Password
					}
					if m.Password != "" && m.Password != "******" {
						mem.Password = passwd(m.Password)
					}
					if err := dbUpsertMember(mem); err != nil {
						c.JSON(200, gin.H{"status": false, "msg": "保存失败"})
					} else {
						c.JSON(200, gin.H{"status": true, "msg": "保存成功"})
					}
				})

				biz.POST("/user-del", func(c *gin.Context) {
					var d struct {
						Mail string `json:"mail"`
					}
					c.ShouldBindJSON(&d)
					if len(dbListMembers()) <= 1 {
						c.JSON(200, gin.H{"status": false, "msg": "系统中必须至少保留一个账号"})
						return
					}
					if err := dbDeleteMember(d.Mail); err != nil {
						c.JSON(200, gin.H{"status": false, "msg": "删除失败"})
					} else {
						c.JSON(200, gin.H{"status": true, "msg": "删除成功"})
					}
				})
				biz.DELETE("/backends", func(c *gin.Context) {
					name := c.Query("name")
					for _, ex := range dbListAPIs() {
						if ex.Name == name && ex.Active {
							c.JSON(200, gin.H{"status": false, "msg": "该节点处于活动状态，请先激活其他节点后再删除"})
							return
						}
					}
					_ = dbDeleteAPI(name)
					loadCache()
					c.JSON(200, gin.H{"status": true})
				})

				// 直播调度
				biz.GET("/sources", func(c *gin.Context) {
					c.JSON(200, dbListSources())
				})
				biz.POST("/sources", func(c *gin.Context) {
					var s M3u8Source
					c.ShouldBindJSON(&s)
					_ = dbUpsertSource(s)
					loadCache()
					go refreshHealthOnce()
					c.JSON(200, gin.H{"status": true})
				})
				biz.DELETE("/sources", func(c *gin.Context) {
					name := c.Query("name")
					_ = dbDeleteSource(name)
					loadCache()
					go refreshHealthOnce()
					c.JSON(200, gin.H{"status": true})
				})

				// 节目映射
				biz.GET("/menu", func(c *gin.Context) {
					c.JSON(200, dbListMenus())
				})
				biz.POST("/menu", func(c *gin.Context) {
					var list []MenuMapping
					c.ShouldBindJSON(&list)
					for _, m := range list {
						_ = dbUpsertMenu(m)
					}
					loadCache()
					c.JSON(200, gin.H{"status": true})
				})
				biz.DELETE("/menu", func(c *gin.Context) {
					id := c.Query("id")
					_ = dbDeleteMenu(id)
					loadCache()
					c.JSON(200, gin.H{"status": true})
				})
				biz.POST("/menu/sync", handleSyncMenuIPTV)
				biz.GET("/health", handleGetHealth)

				// MediaMTX 路由注册
				RegisterMediaMTXRoutes(biz)
			}
		}
	}

	// 健康检查入口 (保持空白)
	r.GET("/", func(c *gin.Context) { c.String(200, "") })

	log.Printf("IPTV 调度系统 v%s 运行在 %s", AppVersion, portStr)
	r.Run(portStr)
}
// renderTemplate 动态渲染 HTML 模板，注入版本号、导航栏等信息
func renderTemplate(c *gin.Context, path string) {
	content, err := embeddedFS.ReadFile(path)
	if err != nil {
		log.Printf("[Error] 模板加载失败 (%s): %v", path, err)
		c.String(500, "Template Error")
		return
	}

	html := string(content)

	// 1. 生成并注入导航栏 (仅当页面包含 {{NAVBAR}} 占位符时)
	if strings.Contains(html, "{{NAVBAR}}") {
		nav := NavbarTemplate
		currentPath := c.Request.URL.Path
		// 设置 active 状态
		nav = strings.ReplaceAll(nav, "{{ACTIVE_API}}",      getBtnActive(currentPath, "/dash/api"))
		nav = strings.ReplaceAll(nav, "{{ACTIVE_MEDIAMTX}}", getBtnActive(currentPath, "/dash/mediamtx"))
		nav = strings.ReplaceAll(nav, "{{ACTIVE_M3U8}}",     getBtnActive(currentPath, "/dash/m3u8"))
		nav = strings.ReplaceAll(nav, "{{ACTIVE_MENU}}",     getBtnActive(currentPath, "/dash/menu"))
		nav = strings.ReplaceAll(nav, "{{ACTIVE_USERS}}",    getBtnActive(currentPath, "/dash/users"))
		nav = strings.ReplaceAll(nav, "{{ACTIVE_SYSTEM}}",   getBtnActive(currentPath, "/dash/system"))
		html = strings.ReplaceAll(html, "{{NAVBAR}}", nav)
	}

	// 2. 注入版本号
	html = strings.ReplaceAll(html, "{{VERSION}}", AppVersion)

	c.Data(200, "text/html; charset=utf-8", []byte(html))
}

func getBtnActive(current, target string) string {
	if current == target {
		return "active"
	}
	return ""
}


func normChannelName(s string) string {
	s = strings.ToUpper(strings.TrimSpace(s))
	s = strings.NewReplacer("-", "", "_", "", " ", "", "频道", "", "高清", "").Replace(s)
	aliases := map[string]string{
		"BTV冬奥纪实": "北京纪实",
		"北京纪实科教": "北京纪实",
		"中国教育1":   "中国教育1",
		"河南法制":    "河南法治",
		"河南新农村":   "河南乡村",
		"梨园":      "河南梨园",
		"武术":      "武术世界",
		"茶":       "中国天气",
		"郑州时政":    "郑州新闻综合",
		"鹤壁综合":    "鹤壁新闻综合",
		"济源综合":    "济源新闻综合",
		"南阳新闻":    "南阳新闻综合",
		"山东教育卫视":  "山东教育",
		"CCTV5PLUS": "CCTV5+",
	}
	if a, ok := aliases[s]; ok {
		return a
	}
	return s
}

func handleSyncMenuIPTV(c *gin.Context) {
	if !dbConnected || sqlDB == nil {
		c.JSON(500, gin.H{"status": false, "msg": "数据库未连接"})
		return
	}
	var body struct {
		URL string `json:"url"`
	}
	_ = c.ShouldBindJSON(&body)
	baseURL := strings.TrimRight(strings.TrimSpace(body.URL), "/")
	if baseURL == "" {
		cacheLock.RLock()
		for _, s := range cacheSources {
			t := strings.ToLower(s.Type)
			if t == "zhuoquiptv" || t == "zhuoqu" || t == "iptv" {
				baseURL = fmt.Sprintf("http://%s:%s", s.IP, s.Port)
				break
			}
		}
		cacheLock.RUnlock()
	}
	if baseURL == "" {
		c.JSON(400, gin.H{"status": false, "msg": "请先添加桌趣 IPTV 调度节点或手动输入地址"})
		return
	}
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "http://" + baseURL
	}

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(baseURL + "/playlist.m3u?type=hls")
	if err != nil {
		c.JSON(502, gin.H{"status": false, "msg": "请求 IPTV 节点失败: " + err.Error()})
		return
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		c.JSON(502, gin.H{"status": false, "msg": "读取播放列表失败: " + err.Error()})
		return
	}

	nameToID := make(map[string]string)
	lines := strings.Split(string(raw), "\n")
	var curName string
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#EXTINF:") {
			if idx := strings.LastIndex(line, ","); idx >= 0 {
				curName = strings.TrimSpace(line[idx+1:])
			}
			continue
		}
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if curName != "" {
			if idx := strings.Index(line, "/hls/"); idx >= 0 {
				rest := line[idx+5:]
				if slash := strings.Index(rest, "/"); slash > 0 {
					chID := rest[:slash]
					key := normChannelName(curName)
					if _, exists := nameToID[key]; !exists {
						nameToID[key] = chID
					}
				}
			}
			curName = ""
		}
	}

	list := dbListMenus()

	matched := 0
	var unmatched []string
	for _, m := range list {
		if chID, ok := nameToID[normChannelName(m.Name)]; ok {
			_ = dbUpdateMenuIptvID(m.ID, chID)
			matched++
		} else {
			unmatched = append(unmatched, m.Name)
		}
	}
	loadCache()
	c.JSON(200, gin.H{"status": true, "matched": matched, "total": len(list), "parsed": len(nameToID), "unmatched": unmatched})
}

type nodeHealth struct {
	Online    bool              `json:"online"`
	Channels  map[string]bool   `json:"-"`
	NameToID  map[string]string `json:"name_to_id,omitempty"` // 规范化频道名 -> 该节点自己的 ch_xxxxxxxx
	ChList    []string          `json:"channels,omitempty"`
	CheckedAt int64             `json:"checked_at"`
}

var (
	healthLock  sync.RWMutex
	healthCache = make(map[string]nodeHealth)
)

func startHealthMonitor() {
	go func() {
		refreshHealthOnce()
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			refreshHealthOnce()
		}
	}()
}

func refreshHealthOnce() {
	cacheLock.RLock()
	sources := append([]M3u8Source(nil), cacheSources...)
	cacheLock.RUnlock()

	cl := &http.Client{Timeout: 3 * time.Second}
	next := make(map[string]nodeHealth, len(sources))
	for _, s := range sources {
		if !s.Active {
			continue
		}
		nh := nodeHealth{Channels: make(map[string]bool), NameToID: make(map[string]string), CheckedAt: time.Now().Unix()}
		arch := strings.ToLower(s.Type)
		if arch == "zhuoquiptv" || arch == "zhuoqu" || arch == "iptv" {
			u := fmt.Sprintf("http://%s:%s/playlist.m3u?type=hls", s.IP, s.Port)
			resp, err := cl.Get(u)
			if err == nil {
				raw, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode == 200 {
					nh.Online = true
					var curName string
					for _, line := range strings.Split(string(raw), "\n") {
						line = strings.TrimSpace(line)
						if strings.HasPrefix(line, "#EXTINF:") {
							if idx := strings.LastIndex(line, ","); idx >= 0 {
								curName = strings.TrimSpace(line[idx+1:])
							}
							continue
						}
						if line == "" || strings.HasPrefix(line, "#") {
							continue
						}
						if idx := strings.Index(line, "/hls/"); idx >= 0 {
							rest := line[idx+5:]
							if slash := strings.Index(rest, "/"); slash > 0 {
								id := rest[:slash]
								if !nh.Channels[id] {
									nh.Channels[id] = true
									nh.ChList = append(nh.ChList, id)
								}
								if curName != "" {
									nkey := normChannelName(curName)
									if _, exists := nh.NameToID[nkey]; !exists {
										nh.NameToID[nkey] = id
									}
								}
							}
						}
						curName = ""
					}
				}
			}
		} else {
			conn, err := net.DialTimeout("tcp", net.JoinHostPort(s.IP, s.Port), 2*time.Second)
			if err == nil {
				nh.Online = true
				_ = conn.Close()
				// 并发探测腾龙每个映射频道的 .m3u8 是否 200 在线
				menus := dbListMenus()
				var mu sync.Mutex
				var wg sync.WaitGroup
				sem := make(chan struct{}, 16)
				for _, m := range menus {
					if m.ID == "" {
						continue
					}
					wg.Add(1)
					go func(id string) {
						defer wg.Done()
						sem <- struct{}{}
						defer func() { <-sem }()
						u := fmt.Sprintf("http://%s:%s/%s.m3u8", s.IP, s.Port, id)
						if resp, err := cl.Head(u); err == nil {
							resp.Body.Close()
							if resp.StatusCode == 200 {
								mu.Lock()
								nh.Channels[id] = true
								nh.ChList = append(nh.ChList, id)
								mu.Unlock()
							}
						}
					}(m.ID)
				}
				wg.Wait()
			}
		}
		next[s.Name] = nh
	}

	healthLock.Lock()
	healthCache = next
	healthLock.Unlock()
}

func resolveNodeTargetID(s M3u8Source, name string) (string, bool) {
	key := strings.ToLower(strings.TrimSpace(name))
	cacheLock.RLock()
	manual := cacheMenuMap[key]
	normName := cacheMenuNames[key]
	cacheLock.RUnlock()

	healthLock.RLock()
	nh, known := healthCache[s.Name]
	healthLock.RUnlock()

	// 1. 优先按该节点实时拉取的“频道名 -> ch_xxxxxxxx”动态匹配（不同服务器 ID 不同也能无缝调度）
	if known && normName != "" {
		if nodeID := nh.NameToID[normName]; nodeID != "" {
			return nodeID, true
		}
	}
	// 2. 其次使用手动关联的 iptv_id
	if manual != "" {
		if !known || len(nh.Channels) == 0 || nh.Channels[manual] {
			return manual, true
		}
		return manual, false
	}
	// 3. 若本身就是 ch_ ID，检查是否在节点上
	if !known || len(nh.Channels) == 0 || nh.Channels[name] {
		return name, true
	}
	return name, false
}

func buildSourceURL(s M3u8Source, name string) string {
	arch := strings.ToLower(s.Type)
	if arch == "zhuoquiptv" || arch == "zhuoqu" || arch == "iptv" {
		targetID, _ := resolveNodeTargetID(s, name)
		return fmt.Sprintf("http://%s:%s/hls/%s/index.m3u8", s.IP, s.Port, targetID)
	}
	return fmt.Sprintf("http://%s:%s/%s.m3u8", s.IP, s.Port, name)
}

func canServe(s M3u8Source, name string) bool {
	healthLock.RLock()
	nh, known := healthCache[s.Name]
	healthLock.RUnlock()
	if !known {
		return true
	}
	if !nh.Online {
		return false
	}
	arch := strings.ToLower(s.Type)
	if arch == "zhuoquiptv" || arch == "zhuoqu" || arch == "iptv" {
		_, ok := resolveNodeTargetID(s, name)
		return ok
	}
	if len(nh.Channels) > 0 && !nh.Channels[name] {
		return false
	}
	return true
}

func pickDispatchURL(sources []M3u8Source, primary M3u8Source, name string) string {
	if canServe(primary, name) {
		return buildSourceURL(primary, name)
	}
	for _, s := range sources {
		if s.Name == primary.Name {
			continue
		}
		if canServe(s, name) {
			return buildSourceURL(s, name)
		}
	}
	return ""
}

func handleGetHealth(c *gin.Context) {
	if c.Query("refresh") == "1" {
		refreshHealthOnce()
	}
	healthLock.RLock()
	defer healthLock.RUnlock()
	c.JSON(200, healthCache)
}
