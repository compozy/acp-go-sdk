package acp

import (
	"context"
	"time"
)

// WithNotificationBackpressure lets the reader wait for space in a full queue.
// During the wait, the reader cannot process later messages, including cancellation.
// The connection closes if the queue stays full for five seconds or the running notification handler waits for a peer response.
// The byte budget still applies before the wait.
func WithNotificationBackpressure() ConnectionOption {
	return func(cfg *connectionConfig) { cfg.notificationBackpressure = true }
}

// The sole reader waits before it assigns a sequence number. An expired wait
// or a dependency on a peer response uses the ordinary overflow path.
// The caller holds notifyMu. Wait releases it for the worker and startPeerWait.
func (c *Connection) waitForNotificationSlot() {
	c.notificationHighWater = cap(c.notificationQueue)
	// Set the flag before checking the queue again. A concurrent dequeue
	// then either frees a slot before the check or wakes the reader.
	c.notificationWaiting.Store(true)
	defer c.notificationWaiting.Store(false)
	expired := false
	timer := time.AfterFunc(notificationQueueDrainTimeout, func() {
		c.notifyMu.Lock()
		expired = true
		c.notifyCond.Broadcast()
		c.notifyMu.Unlock()
	})
	defer timer.Stop()
	for !expired && len(c.notificationQueue) == cap(c.notificationQueue) && c.peerWaits[c.completedNotificationSeq+1] == 0 {
		c.notifyCond.Wait()
	}
}

// The next handler can block. Wake the reader as soon as a slot is free.
func (c *Connection) wakeNotificationReader() {
	c.notifyMu.Lock()
	c.notifyCond.Broadcast()
	c.notifyMu.Unlock()
}

// NotificationQueueStats reports the current and highest observed number of waiting notifications.
type NotificationQueueStats struct {
	Capacity      int
	Queued        int
	HighWaterMark int
}

// NotificationQueueStats returns one snapshot of the inbound queue.
func (c *Connection) NotificationQueueStats() NotificationQueueStats {
	if c == nil {
		return NotificationQueueStats{}
	}
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	return NotificationQueueStats{
		Capacity:      cap(c.notificationQueue),
		Queued:        len(c.notificationQueue),
		HighWaterMark: c.notificationHighWater,
	}
}

// Cause returns the error that closed the connection, or nil while it is open.
func (c *Connection) Cause() error {
	return context.Cause(c.ctx)
}
