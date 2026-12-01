/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, tearsful
 */

package geoupdate

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/daeuniverse/dae-wing/db"
	"github.com/daeuniverse/dae-wing/graphql/service/config"
	"github.com/robfig/cron/v3"
	"github.com/sirupsen/logrus"
)

// DefaultCron is Thursday 10:00:00 local time (seconds-enabled cron).
const DefaultCron = db.DefaultGeoUpdateCron

// CronDisabled is the persisted value when the user turns off scheduled GEO updates.
// API/UI still use empty string for "off"; legacy DB empty is migrated to DefaultCron.
const CronDisabled = "off"

// DefaultGeoDir is the hard-coded TARGET_DIR in docker/glider/update_geo.sh.
const DefaultGeoDir = "/usr/local/share/daed"

// DefaultTmpDir is the hard-coded TMP_DIR in docker/glider/update_geo.sh.
const DefaultTmpDir = "/tmp/geo_update"

// maxGeofileBytes caps a single download to avoid filling the disk on a bad upstream.
const maxGeofileBytes = 256 << 20 // 256 MiB

var cronParser = cron.NewParser(
	cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

type geofileEntry struct {
	FileName string
	URLs     []string
}

// defaultAllowlist follows docker/glider/update_geo.sh (+ custom.dat shipped in the image).
func defaultAllowlist() map[string]geofileEntry {
	return map[string]geofileEntry{
		"geoip.dat": {
			FileName: "geoip.dat",
			URLs: []string{
				"https://cdn.jsdelivr.net/gh/Loyalsoldier/v2ray-rules-dat@release/geoip.dat",
				"https://github.com/Loyalsoldier/v2ray-rules-dat/releases/latest/download/geoip.dat",
				"https://raw.githubusercontent.com/v2rayA/dist-v2ray-rules-dat/master/geoip.dat",
			},
		},
		"geosite.dat": {
			FileName: "geosite.dat",
			URLs: []string{
				"https://cdn.jsdelivr.net/gh/Loyalsoldier/v2ray-rules-dat@release/geosite.dat",
				"https://github.com/Loyalsoldier/v2ray-rules-dat/releases/latest/download/geosite.dat",
				"https://raw.githubusercontent.com/v2rayA/dist-v2ray-rules-dat/master/geosite.dat",
			},
		},
		"custom.dat": {
			FileName: "custom.dat",
			URLs: []string{
				"https://cdn.jsdelivr.net/gh/Loyalsoldier/domain-list-custom@release/geosite.dat",
				"https://github.com/Loyalsoldier/domain-list-custom/releases/latest/download/geosite.dat",
			},
		},
	}
}

// GeoDir returns the install directory and keeps DAE_LOCATION_ASSET normalized
// so LocationFinder (raw getenv) always matches geoupdate installs.
func GeoDir() string {
	return EnsureLocationAsset()
}

// EnsureLocationAsset normalizes DAE_LOCATION_ASSET (trim + Clean) and persists it
// back into the environment. LocationFinder reads the raw env without trimming, so
// we must Setenv the cleaned value or install/lookup paths can diverge.
// Call before dae.Run. Empty/unset → DefaultGeoDir.
func EnsureLocationAsset() string {
	cur := strings.TrimSpace(os.Getenv("DAE_LOCATION_ASSET"))
	if cur == "" {
		cur = DefaultGeoDir
		logrus.Infof("未设置 DAE_LOCATION_ASSET，默认使用 %s", cur)
	} else {
		cur = filepath.Clean(cur)
	}
	_ = os.Setenv("DAE_LOCATION_ASSET", cur)
	return cur
}

func isCronDisabled(expr string) bool {
	expr = strings.TrimSpace(expr)
	return expr == "" || strings.EqualFold(expr, CronDisabled)
}

func ValidateCron(expr string) error {
	expr = strings.TrimSpace(expr)
	if isCronDisabled(expr) {
		return nil
	}
	if _, err := cronParser.Parse(expr); err != nil {
		return fmt.Errorf("invalid geoUpdateCron %q: %w", expr, err)
	}
	return nil
}

// GetCron returns the schedule for API/UI. Disabled schedules are returned as "".
func GetCron() (string, error) {
	var sys db.System
	if err := db.FirstOrCreateSystem(db.DB(context.TODO()), &sys).Error; err != nil {
		return "", err
	}
	expr := strings.TrimSpace(sys.GeoUpdateCron)
	if isCronDisabled(expr) {
		return "", nil
	}
	return expr, nil
}

func SetCron(expr string) error {
	expr = strings.TrimSpace(expr)
	if err := ValidateCron(expr); err != nil {
		return err
	}
	stored := expr
	if isCronDisabled(expr) {
		stored = CronDisabled
	}
	var sys db.System
	if err := db.FirstOrCreateSystem(db.DB(context.TODO()), &sys).Error; err != nil {
		return err
	}
	return db.DB(context.TODO()).Model(&sys).Update("geo_update_cron", stored).Error
}

// migrateLegacyEmptyCron upgrades buggy/legacy "" rows to DefaultCron.
// Intentional disable is stored as CronDisabled ("off"), so it is left alone.
func migrateLegacyEmptyCron() error {
	var sys db.System
	if err := db.FirstOrCreateSystem(db.DB(context.TODO()), &sys).Error; err != nil {
		return err
	}
	if strings.TrimSpace(sys.GeoUpdateCron) != "" {
		return nil
	}
	if err := db.DB(context.TODO()).Model(&sys).Update("geo_update_cron", DefaultCron).Error; err != nil {
		return err
	}
	logrus.Infof("Geofile schedule: migrated legacy empty cron → %s", DefaultCron)
	return nil
}

// UpdateGeofile mirrors docker/glider/update_geo.sh:
// download under /tmp/geo_update/<id> → verify → backup → mv into /usr/local/share/daed → reload.
func UpdateGeofile(fileName string) error {
	updateMu.Lock()
	defer updateMu.Unlock()

	fileName = strings.TrimSpace(fileName)
	allow := defaultAllowlist()
	if fileName != "" {
		if _, ok := allow[fileName]; !ok {
			return fmt.Errorf("invalid geofile name: %q (allowed: geoip.dat, geosite.dat, custom.dat)", fileName)
		}
	}

	destDir := GeoDir()
	if err := os.MkdirAll(destDir, 0755); err != nil {
		return fmt.Errorf("create geo dir %s: %w", destDir, err)
	}
	if err := os.MkdirAll(DefaultTmpDir, 0755); err != nil {
		return fmt.Errorf("create temp root %s: %w", DefaultTmpDir, err)
	}
	// Unique workdir per run so concurrent/manual+cron never share partial downloads.
	tmpDir, err := os.MkdirTemp(DefaultTmpDir, "run-*")
	if err != nil {
		return fmt.Errorf("create temp dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(tmpDir)
	}()

	keys := []string{"geosite.dat", "geoip.dat", "custom.dat"}
	if fileName != "" {
		keys = []string{fileName}
	}

	beginProgress(len(keys))
	defer func() {
		// Leave terminal Done/Error snapshot for UI; idle is restored on next begin.
	}()

	logrus.Infof("GEO 更新开始：临时目录=%s 目标目录=%s", tmpDir, destDir)

	type staged struct {
		name    string
		tmpPath string
		dest    string
	}
	var files []staged

	for i, key := range keys {
		entry := allow[key]
		tmpPath := filepath.Join(tmpDir, entry.FileName)
		dest := filepath.Join(destDir, entry.FileName)
		setPhase(PhaseDownload, entry.FileName, "下载中", i+1)
		if err := downloadToFile(entry.URLs, tmpPath, dest); err != nil {
			setProgressError(err)
			return fmt.Errorf("下载 %s 失败: %w", entry.FileName, err)
		}
		setPhase(PhaseVerify, entry.FileName, "校验中", i+1)
		fi, err := os.Stat(tmpPath)
		if err != nil || fi.Size() <= 0 {
			err := fmt.Errorf("下载的 %s 为空或不存在", entry.FileName)
			setProgressError(err)
			return err
		}
		files = append(files, staged{
			name:    entry.FileName,
			tmpPath: tmpPath,
			dest:    dest,
		})
		logrus.Infof("GEO 文件下载完成：%s（%d 字节）", entry.FileName, fi.Size())
	}

	// Backup existing live files, then mv from /tmp into TARGET_DIR.
	// On mid-batch failure, restore previously installed files from their backups.
	type installed struct {
		dest string
		bak  string
	}
	var done []installed

	rollback := func() {
		for i := len(done) - 1; i >= 0; i-- {
			item := done[i]
			if item.bak == "" {
				continue
			}
			if err := copyFile(item.bak, item.dest); err != nil {
				logrus.Warnf("回滚 %s（自 %s）失败: %v", item.dest, item.bak, err)
				continue
			}
			logrus.Warnf("已从备份回滚 %s", item.dest)
		}
	}

	restoreOne := func(dest, bak string) {
		if bak == "" {
			return
		}
		if err := copyFile(bak, dest); err != nil {
			logrus.Warnf("恢复 %s（自 %s）失败: %v", dest, bak, err)
			return
		}
		logrus.Warnf("已从备份恢复 %s", dest)
	}

	for i, f := range files {
		setPhase(PhaseBackup, f.name, "备份中", i+1)
		bak := ""
		if _, err := os.Stat(f.dest); err == nil {
			bak = filepath.Join(os.TempDir(), fmt.Sprintf("%s.backup.%s", f.name, time.Now().Format("20060102_150405")))
			if err := copyFile(f.dest, bak); err != nil {
				logrus.Warnf("备份 %s 失败: %v", f.dest, err)
				bak = ""
			} else {
				logrus.Infof("已备份 %s → %s", f.dest, bak)
			}
		}
		setPhase(PhaseInstall, f.name, "安装中", i+1)
		if err := os.Rename(f.tmpPath, f.dest); err != nil {
			// Cross-device: copy then remove temp.
			if err2 := copyFile(f.tmpPath, f.dest); err2 != nil {
				restoreOne(f.dest, bak)
				rollback()
				err := fmt.Errorf("安装 %s → %s 失败: rename=%v copy=%v", f.name, f.dest, err, err2)
				setProgressError(err)
				return err
			}
			_ = os.Remove(f.tmpPath)
		}
		_ = os.Chmod(f.dest, 0644)
		fi, err := os.Stat(f.dest)
		if err != nil || fi.Size() <= 0 {
			restoreOne(f.dest, bak)
			rollback()
			err := fmt.Errorf("安装后的 %s 为空或不存在", f.dest)
			setProgressError(err)
			return err
		}
		done = append(done, installed{dest: f.dest, bak: bak})
		logrus.Infof("GEO 文件已安装：%s（%d 字节）", f.dest, fi.Size())
	}

	// Keep newly installed files even if reload fails: dae may already be using
	// them, and the next successful reload should see the updated assets.
	setPhase(PhaseReload, "", "重载服务", len(files))
	if err := reloadService(); err != nil {
		setProgressError(err)
		return err
	}
	setPhase(PhaseDone, "", "完成", len(files))
	return nil
}

func estimateTotal(fileName, destPath string, contentLength int64) int64 {
	if contentLength > 0 {
		return contentLength
	}
	if fi, err := os.Stat(destPath); err == nil && fi.Size() > 0 {
		return fi.Size()
	}
	switch fileName {
	case "geosite.dat":
		return 12 << 20
	case "geoip.dat":
		return 17 << 20
	case "custom.dat":
		return 3 << 20
	default:
		return -1
	}
}

func downloadToFile(urls []string, tmpPath, destPath string) error {
	client := &http.Client{Timeout: 5 * time.Minute}
	var lastErr error
	fileName := filepath.Base(tmpPath)
	for _, url := range urls {
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			lastErr = err
			continue
		}
		req.Header.Set("User-Agent", "daed-geoupdate/1.0")
		// Prefer identity so Content-Length is available for progress.
		req.Header.Set("Accept-Encoding", "identity")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", url, err)
			logrus.Warnf("下载失败：%v", lastErr)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			lastErr = fmt.Errorf("%s: HTTP %d", url, resp.StatusCode)
			logrus.Warnf("下载失败：%v", lastErr)
			continue
		}
		f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
		if err != nil {
			resp.Body.Close()
			return err
		}
		total := estimateTotal(fileName, destPath, resp.ContentLength)
		setDownloadBytes(0, total)
		reader := &countingReader{r: io.LimitReader(resp.Body, maxGeofileBytes+1), total: total}
		// LimitReader stops at max+1 so we can detect oversized bodies.
		n, copyErr := io.Copy(f, reader)
		closeErr := f.Close()
		resp.Body.Close()
		if copyErr != nil || closeErr != nil || n <= 0 {
			os.Remove(tmpPath)
			if copyErr != nil {
				lastErr = copyErr
			} else if closeErr != nil {
				lastErr = closeErr
			} else {
				lastErr = fmt.Errorf("%s: 响应体为空", url)
			}
			continue
		}
		if n > maxGeofileBytes {
			os.Remove(tmpPath)
			lastErr = fmt.Errorf("%s: 超过大小限制（%d 字节）", url, maxGeofileBytes)
			logrus.Warnf("下载失败：%v", lastErr)
			continue
		}
		setDownloadBytes(n, n)
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	return fmt.Errorf("所有镜像均无法下载 %s", filepath.Base(tmpPath))
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func reloadService() error {
	var sys db.System
	if err := db.FirstOrCreateSystem(db.DB(context.TODO()), &sys).Error; err != nil {
		return err
	}
	if !sys.Running {
		logrus.Infof("GEO 文件已安装到 %s；daed 未运行，跳过重载", GeoDir())
		return nil
	}
	tx := db.BeginTx(context.TODO())
	if _, err := config.Run(tx, false); err != nil {
		tx.Rollback()
		return fmt.Errorf("GEO 文件已安装但服务重载失败: %w", err)
	}
	tx.Commit()
	logrus.Info("GEO 更新完成，服务已重载")
	return nil
}

var (
	mu       sync.Mutex
	updateMu sync.Mutex // serialize downloads/installs
	c        *cron.Cron
	entry    cron.EntryID
)

func Start() {
	mu.Lock()
	defer mu.Unlock()
	EnsureLocationAsset()
	if c == nil {
		c = cron.New(
			cron.WithLocation(time.Local),
			cron.WithSeconds(),
			cron.WithChain(cron.SkipIfStillRunning(cron.DefaultLogger)),
		)
		c.Start()
	}
	// Legacy "" (buggy FirstOrCreate / pre-sentinel Off) → DefaultCron.
	// Explicit Off is persisted as CronDisabled and must not be re-seeded.
	if err := migrateLegacyEmptyCron(); err != nil {
		logrus.Warnf("geoupdate migrate cron: %v", err)
	}
	if err := rescheduleLocked(); err != nil {
		logrus.Warnf("geoupdate schedule: %v", err)
	}
}

func Reschedule() error {
	mu.Lock()
	defer mu.Unlock()
	return rescheduleLocked()
}

func rescheduleLocked() error {
	if c == nil {
		return nil
	}
	if entry != 0 {
		c.Remove(entry)
		entry = 0
	}
	expr, err := GetCron()
	if err != nil {
		return err
	}
	expr = strings.TrimSpace(expr)
	if isCronDisabled(expr) {
		logrus.Info("GEO 定时更新已关闭")
		return nil
	}
	if err := ValidateCron(expr); err != nil {
		return err
	}
	id, err := c.AddFunc(expr, func() {
		logrus.Info("开始执行 GEO 定时更新…")
		if err := UpdateGeofile(""); err != nil {
			logrus.Warnf("GEO 定时更新失败: %v", err)
			return
		}
		logrus.Info("GEO 定时更新完成")
	})
	if err != nil {
		return err
	}
	entry = id
	logrus.Infof("GEO 定时更新已启用：%s（目标目录=%s）", expr, GeoDir())
	return nil
}
