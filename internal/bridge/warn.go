package bridge

import (
	"fmt"
	"os"
	"sync"
	"time"
)

var warnings = make(map[string]time.Time)
var warningMu sync.Mutex

func Warn(message string) {
	WarnBatch(message, 0)
}

func WarnBatch(message string, size int) {
	warningMu.Lock()
	if time.Since(warnings[message]) < time.Minute {
		warningMu.Unlock()
		return
	}
	if len(warnings) >= 64 {
		for key := range warnings {
			delete(warnings, key)
			break
		}
	}
	warnings[message] = time.Now()
	warningMu.Unlock()
	if size > 0 {
		message += fmt.Sprintf(" [batch size: %d]", size)
	}
	fmt.Fprintln(os.Stderr, "MonoTelemetry:", message)
}
