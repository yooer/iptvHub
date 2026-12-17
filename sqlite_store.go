package main

import (
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	_ "modernc.org/sqlite"
)

var sqlDB *sql.DB

func initSQLite(dbPath string) error {
	if sqlDB != nil {
		_ = sqlDB.Close()
		sqlDB = nil
	}
	if dir := filepath.Dir(dbPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	db, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		return err
	}
	schema := `
CREATE TABLE IF NOT EXISTS members (
	mail TEXT PRIMARY KEY,
	password TEXT NOT NULL,
	level INTEGER NOT NULL DEFAULT 100,
	name TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS proxy_api (
	name TEXT PRIMARY KEY,
	ip TEXT NOT NULL,
	state INTEGER NOT NULL DEFAULT 0,
	active INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS proxy_m3u8 (
	name TEXT PRIMARY KEY,
	type TEXT NOT NULL,
	ip TEXT NOT NULL,
	port TEXT NOT NULL,
	active INTEGER NOT NULL DEFAULT 0,
	weight INTEGER NOT NULL DEFAULT 5
);
CREATE TABLE IF NOT EXISTS proxy_menu (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	iptv_id TEXT NOT NULL DEFAULT '',
	sort INTEGER NOT NULL DEFAULT 0,
	active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS mediamtx_nodes (
	ip TEXT PRIMARY KEY,
	data TEXT NOT NULL
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return err
	}

	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM members`).Scan(&cnt); err == nil && cnt == 0 {
		h := md5.Sum([]byte("123456"))
		_, _ = db.Exec(`INSERT INTO members(mail, password, level, name) VALUES(?, ?, 100, '超级管理员')`,
			"admin@iptv.com", passwd(hex.EncodeToString(h[:])))
		log.Println("[初始化] SQLite 已创建默认管理员: admin@iptv.com / 123456")
	}

	sqlDB = db
	dbConnected = true
	log.Printf("[数据库] SQLite 已就绪: %s", dbPath)
	loadCache()
	return nil
}

func dbListMembers() []Member {
	rows, err := sqlDB.Query(`SELECT mail, password, level, name FROM members ORDER BY mail ASC`)
	if err != nil {
		return []Member{}
	}
	defer rows.Close()
	list := []Member{}
	for rows.Next() {
		var m Member
		if err := rows.Scan(&m.Mail, &m.Password, &m.Level, &m.Name); err == nil {
			list = append(list, m)
		}
	}
	return list
}

func dbFindMember(mail string) (Member, bool) {
	var m Member
	err := sqlDB.QueryRow(`SELECT mail, password, level, name FROM members WHERE mail=?`, mail).
		Scan(&m.Mail, &m.Password, &m.Level, &m.Name)
	return m, err == nil
}

func dbUpsertMember(m Member) error {
	_, err := sqlDB.Exec(`INSERT INTO members(mail, password, level, name) VALUES(?, ?, ?, ?)
		ON CONFLICT(mail) DO UPDATE SET password=excluded.password, level=excluded.level, name=excluded.name`,
		m.Mail, m.Password, m.Level, m.Name)
	return err
}

func dbDeleteMember(mail string) error {
	_, err := sqlDB.Exec(`DELETE FROM members WHERE mail=?`, mail)
	return err
}

func dbListAPIs() []APIBackend {
	rows, err := sqlDB.Query(`SELECT name, ip, state, active FROM proxy_api ORDER BY name ASC`)
	if err != nil {
		return []APIBackend{}
	}
	defer rows.Close()
	list := []APIBackend{}
	for rows.Next() {
		var a APIBackend
		var st, act int
		if err := rows.Scan(&a.Name, &a.IP, &st, &act); err == nil {
			a.State, a.Active = st != 0, act != 0
			list = append(list, a)
		}
	}
	return list
}

func dbUpsertAPI(a APIBackend) error {
	st, act := 0, 0
	if a.State {
		st = 1
	}
	if a.Active {
		act = 1
	}
	_, err := sqlDB.Exec(`INSERT INTO proxy_api(name, ip, state, active) VALUES(?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET ip=excluded.ip, state=excluded.state, active=excluded.active`,
		a.Name, a.IP, st, act)
	return err
}

func dbDeleteAPI(name string) error {
	_, err := sqlDB.Exec(`DELETE FROM proxy_api WHERE name=?`, name)
	return err
}

func dbListSources() []M3u8Source {
	rows, err := sqlDB.Query(`SELECT name, type, ip, port, active, weight FROM proxy_m3u8 ORDER BY name ASC`)
	if err != nil {
		return []M3u8Source{}
	}
	defer rows.Close()
	list := []M3u8Source{}
	for rows.Next() {
		var s M3u8Source
		var act int
		if err := rows.Scan(&s.Name, &s.Type, &s.IP, &s.Port, &act, &s.Weight); err == nil {
			s.Active = act != 0
			list = append(list, s)
		}
	}
	return list
}

func dbUpsertSource(s M3u8Source) error {
	act := 0
	if s.Active {
		act = 1
	}
	_, err := sqlDB.Exec(`INSERT INTO proxy_m3u8(name, type, ip, port, active, weight) VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(name) DO UPDATE SET type=excluded.type, ip=excluded.ip, port=excluded.port, active=excluded.active, weight=excluded.weight`,
		s.Name, s.Type, s.IP, s.Port, act, s.Weight)
	return err
}

func dbDeleteSource(name string) error {
	_, err := sqlDB.Exec(`DELETE FROM proxy_m3u8 WHERE name=?`, name)
	return err
}

func dbListMenus() []MenuMapping {
	rows, err := sqlDB.Query(`SELECT id, name, iptv_id, sort, active FROM proxy_menu ORDER BY sort ASC, id ASC`)
	if err != nil {
		return []MenuMapping{}
	}
	defer rows.Close()
	list := []MenuMapping{}
	for rows.Next() {
		var m MenuMapping
		var act int
		if err := rows.Scan(&m.ID, &m.Name, &m.IptvID, &m.Sort, &act); err == nil {
			m.Active = act != 0
			list = append(list, m)
		}
	}
	return list
}

func dbUpsertMenu(m MenuMapping) error {
	act := 0
	if m.Active {
		act = 1
	}
	_, err := sqlDB.Exec(`INSERT INTO proxy_menu(id, name, iptv_id, sort, active) VALUES(?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET name=excluded.name, iptv_id=excluded.iptv_id, sort=excluded.sort, active=excluded.active`,
		m.ID, m.Name, m.IptvID, m.Sort, act)
	return err
}

func dbUpdateMenuIptvID(id, iptvID string) error {
	_, err := sqlDB.Exec(`UPDATE proxy_menu SET iptv_id=? WHERE id=?`, iptvID, id)
	return err
}

func dbDeleteMenu(id string) error {
	_, err := sqlDB.Exec(`DELETE FROM proxy_menu WHERE id=?`, id)
	return err
}

func dbListMtxNodes() []MediaMTXNode {
	rows, err := sqlDB.Query(`SELECT data FROM mediamtx_nodes ORDER BY ip ASC`)
	if err != nil {
		return []MediaMTXNode{}
	}
	defer rows.Close()
	list := []MediaMTXNode{}
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err == nil {
			var n MediaMTXNode
			if json.Unmarshal([]byte(raw), &n) == nil {
				list = append(list, n)
			}
		}
	}
	return list
}

func dbFindMtxNode(ip string) (MediaMTXNode, bool) {
	var raw string
	if err := sqlDB.QueryRow(`SELECT data FROM mediamtx_nodes WHERE ip=?`, ip).Scan(&raw); err != nil {
		return MediaMTXNode{}, false
	}
	var n MediaMTXNode
	return n, json.Unmarshal([]byte(raw), &n) == nil
}

func dbUpsertMtxNode(n MediaMTXNode) error {
	b, err := json.Marshal(n)
	if err != nil {
		return err
	}
	_, err = sqlDB.Exec(`INSERT INTO mediamtx_nodes(ip, data) VALUES(?, ?)
		ON CONFLICT(ip) DO UPDATE SET data=excluded.data`, n.IP, string(b))
	return err
}

func dbSetMtxStatus(ip string, status int, version string) {
	n, ok := dbFindMtxNode(ip)
	if !ok {
		return
	}
	n.Status = status
	if version != "" {
		n.Version = version
	}
	_ = dbUpsertMtxNode(n)
}

func dbDeleteMtxNode(ip string) error {
	_, err := sqlDB.Exec(`DELETE FROM mediamtx_nodes WHERE ip=?`, ip)
	return err
}

func importFromMongo(uri, dbName string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cl, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return "", err
	}
	defer cl.Disconnect(ctx)
	db := cl.Database(dbName)

	var cMem, cAPI, cSrc, cMenu, cMtx int
	if cur, err := db.Collection("Members").Find(ctx, bson.M{}); err == nil {
		var list []Member
		if cur.All(ctx, &list) == nil {
			for _, x := range list {
				if x.Mail != "" {
					_ = dbUpsertMember(x)
					cMem++
				}
			}
		}
		cur.Close(ctx)
	}
	if cur, err := db.Collection("proxy_api").Find(ctx, bson.M{}); err == nil {
		var list []APIBackend
		if cur.All(ctx, &list) == nil {
			for _, x := range list {
				if x.Name != "" {
					_ = dbUpsertAPI(x)
					cAPI++
				}
			}
		}
		cur.Close(ctx)
	}
	if cur, err := db.Collection("proxy_m3u8").Find(ctx, bson.M{}); err == nil {
		var list []M3u8Source
		if cur.All(ctx, &list) == nil {
			for _, x := range list {
				if x.Name != "" {
					_ = dbUpsertSource(x)
					cSrc++
				}
			}
		}
		cur.Close(ctx)
	}
	if cur, err := db.Collection("proxy_menu").Find(ctx, bson.M{}); err == nil {
		var list []MenuMapping
		if cur.All(ctx, &list) == nil {
			for _, x := range list {
				if x.ID != "" {
					_ = dbUpsertMenu(x)
					cMenu++
				}
			}
		}
		cur.Close(ctx)
	}
	if cur, err := db.Collection("mediamtx_nodes").Find(ctx, bson.M{}); err == nil {
		var list []MediaMTXNode
		if cur.All(ctx, &list) == nil {
			for _, x := range list {
				if x.IP != "" {
					_ = dbUpsertMtxNode(x)
					cMtx++
				}
			}
		}
		cur.Close(ctx)
	}
	loadCache()
	return fmt.Sprintf("迁移完成: 管理员=%d, API节点=%d, 调度节点=%d, 节目映射=%d, MediaMTX节点=%d",
		cMem, cAPI, cSrc, cMenu, cMtx), nil
}
