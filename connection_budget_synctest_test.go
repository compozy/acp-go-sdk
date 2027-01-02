//go:build go1.25

package acp

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

// The Go 1.21 module defaults to asynchronous timer channels. The virtual
// clock needs synchronous channels on Go 1.25 and 1.26.
func testNotificationClock(t *testing.T, run func(*testing.T)) {
	t.Helper()
	t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",asynctimerchan=0")
	synctest.Test(t, run)
}

func TestConnectionBudget_SlowHandlerRecovers(t *testing.T) {
	testNotificationClock(t, func(t *testing.T) {
		p := newBudgetPeer(t)
		g := newGate(t, "session/update")
		line := notificationLine(t, g.method, 128)
		c := newBudgetConnection(t, p, g.handler, WithByteBudget(line.size()),
			WithNotificationBackpressureContext(context.Background(), 8*time.Second))
		writes := p.writeAll(line, 1, 3)
		synctest.Wait()
		<-time.After(6 * time.Second)
		if !isOpen(c.Done()) || !isOpen(writes) || g.entered.Load() != 1 {
			t.Fatalf("after six seconds: handled %d updates, disconnect = %v", g.entered.Load(), c.Cause())
		}
		waitHeld(t, c, line.size(), 0)
		g.open()
		waitDone(t, writes)
		synctest.Wait()
		if !isOpen(c.Done()) || g.entered.Load() != 3 {
			t.Fatalf("after recovery: handled %d updates, disconnect = %v", g.entered.Load(), c.Cause())
		}
		waitHeld(t, c, 0, 0)
	})
}

func TestConnectionBudget_ProgressRestartsByteWait(t *testing.T) {
	testNotificationClock(t, func(t *testing.T) {
		p := newBudgetPeer(t)
		var delivered int
		handler := func(_ context.Context, method string, _ json.RawMessage) (any, *RequestError) {
			if method == "_small" {
				<-time.After(4 * time.Second)
			}
			delivered++
			return nil, nil
		}
		c := newBudgetConnection(t, p, handler, WithByteBudget(384), WithNotificationBackpressure())
		small := notificationLine(t, "_small", 128)
		waitDone(t, p.writeAll(small, 1, 3))
		p.write(notificationLine(t, "_large", 384).number(4))
		synctest.Wait()
		waitHeld(t, c, 384, 0)
		<-time.After(13 * time.Second)
		synctest.Wait()
		if !isOpen(c.Done()) || delivered != 4 {
			t.Fatalf("after three slow completions: handled %d updates, disconnect = %v", delivered, c.Cause())
		}
		waitHeld(t, c, 0, 0)
	})
}
