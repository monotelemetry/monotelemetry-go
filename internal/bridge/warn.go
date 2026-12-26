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
	fmt.Fprintln(os.Stderr, "MonoTelemetry:", message)
}
