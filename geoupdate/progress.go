/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, tearsful
 */

package geoupdate

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

// Progress phases exposed to the UI.
const (
	PhaseIdle     = "idle"
	PhaseDownload = "download"
	PhaseVerify   = "verify"
	PhaseBackup   = "backup"
	PhaseInstall  = "install"
	PhaseReload   = "reload"
	PhaseDone     = "done"
	PhaseError    = "error"
)

// ProgressSnapshot is a point-in-time view of an in-flight geofile update.
type ProgressSnapshot struct {
	Active     bool
	Phase      string
	FileName   string
	FileIndex  int32
	FileTotal  int32
	BytesRead  int64
	BytesTotal int64   // -1 when Content-Length is unknown
	Percent    float64 // -1 when unknown
	Message    string
	Error      string
}

type progressState struct {
	mu sync.RWMutex
	s  ProgressSnapshot
}

var liveProgress = &progressState{
	s: ProgressSnapshot{Phase: PhaseIdle, BytesTotal: -1, Percent: -1},
}

// GetProgress returns the latest download/install progress for GraphQL polling.
func GetProgress() ProgressSnapshot {
	liveProgress.mu.RLock()
	defer liveProgress.mu.RUnlock()
	return liveProgress.s
}

func setProgress(mutate func(*ProgressSnapshot)) {
	liveProgress.mu.Lock()
	defer liveProgress.mu.Unlock()
	mutate(&liveProgress.s)
}

func resetProgressIdle() {
	setProgress(func(s *ProgressSnapshot) {
		*s = ProgressSnapshot{Phase: PhaseIdle, BytesTotal: -1, Percent: -1}
	})
}

func beginProgress(fileTotal int) {
	setProgress(func(s *ProgressSnapshot) {
		*s = ProgressSnapshot{
			Active:     true,
			Phase:      PhaseDownload,
			FileTotal:  int32(fileTotal),
			FileIndex:  0,
			BytesTotal: -1,
			Percent:    -1,
			Message:    "开始",
		}
	})
}

func setPhase(phase, fileName, message string, fileIndex int) {
	setProgress(func(s *ProgressSnapshot) {
		s.Active = phase != PhaseDone && phase != PhaseError && phase != PhaseIdle
		s.Phase = phase
		s.FileName = fileName
		s.FileIndex = int32(fileIndex)
		s.Message = message
		if phase == PhaseDownload {
			s.BytesRead = 0
			s.BytesTotal = -1
			s.Percent = -1
		}
		if phase == PhaseDone || phase == PhaseError {
			s.Active = phase == PhaseError // keep error visible briefly; done clears active
			if phase == PhaseDone {
				s.Active = false
				s.Percent = 100
			}
		}
	})
}

func setProgressError(err error) {
	setProgress(func(s *ProgressSnapshot) {
		s.Active = false
		s.Phase = PhaseError
		if err != nil {
			s.Error = err.Error()
			s.Message = err.Error()
		}
	})
}

func setDownloadBytes(read, total int64) {
	setProgress(func(s *ProgressSnapshot) {
		s.Phase = PhaseDownload
		s.Active = true
		s.BytesRead = read
		s.BytesTotal = total
		if total > 0 {
			s.Percent = float64(read) * 100 / float64(total)
			if s.Percent > 100 {
				s.Percent = 100
			}
			s.Message = fmt.Sprintf("%.1f%%", s.Percent)
		} else {
			s.Percent = -1
			s.BytesTotal = -1
			s.Message = fmt.Sprintf("%d bytes", read)
		}
	})
}

// countingReader reports download progress while copying the response body.
// Updates are throttled so the UI can poll meaningful steps without lock thrash.
type countingReader struct {
	r        io.Reader
	total    int64
	read     atomic.Int64
	lastEmit atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	var cur int64
	if n > 0 {
		cur = c.read.Add(int64(n))
	} else {
		cur = c.read.Load()
	}
	// Emit every 64 KiB, and always on EOF/error (even with n==0) so the
	// final snapshot matches the copied byte count without caller help.
	if n > 0 || err != nil {
		prev := c.lastEmit.Load()
		force := err != nil || (c.total > 0 && cur >= c.total)
		if force || cur-prev >= 64*1024 || prev == 0 {
			c.lastEmit.Store(cur)
			setDownloadBytes(cur, c.total)
		}
	}
	return n, err
}
