package acp

import (
	"context"
	"time"
)

// WithNotificationBackpressure lets the reader wait for bytes or a queue slot.
// During the wait, the reader cannot process later messages, including cancellation.
// A single notification larger than the budget closes the connection immediately.
// A wait closes the connection after five seconds or when a synchronous request
// from the running notification handler needs a peer response.
func WithNotificationBackpressure() ConnectionOption {
	return WithNotificationBackpressureContext(context.Background())
}

// WithNotificationBackpressureContext also ends a blocked wait and closes the
// connection when ctx ends. Use the transport lifetime, not a request context.
// The owner must still close the transport to interrupt a blocked Read or Write.
func WithNotificationBackpressureContext(ctx context.Context) ConnectionOption {
	return func(cfg *connectionConfig) { cfg.notificationBackpressure = ctx }
}

// The sole reader holds notifyMu until it assigns the sequence number.
// A dequeue frees a slot. Handler completion releases bytes and signals notifyCond.
// Neither path holds the budget lock while acquiring notifyMu.
func (c *Connection) waitForNotificationSlot(size int) error {
	if size > c.budget.maxBytes {
		return errByteBudgetExceeded
	}
	held := c.budget.holdNotification(size)
	ctx := c.notificationBackpressure
	if held && (ctx == nil || len(c.notificationQueue) < cap(c.notificationQueue)) {
		return nil
	}
	if ctx == nil {
		return errByteBudgetExceeded
	}

	if len(c.notificationQueue) == cap(c.notificationQueue) {
		c.notificationHighWater = cap(c.notificationQueue)
	}
	c.notificationWaiting = true
	defer func() { c.notificationWaiting = false }()
	stop := context.AfterFunc(ctx, c.wakeNotificationReader)
	defer stop()
	expired := false
	timer := time.AfterFunc(notificationQueueDrainTimeout, func() {
		c.notifyMu.Lock()
		expired = true
		c.notifyCond.Broadcast()
		c.notifyMu.Unlock()
	})
	defer timer.Stop()
	for {
		if ctx.Err() != nil || c.ctx.Err() != nil {
			if held {
				c.budget.releaseNotification(size)
			}
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return context.Cause(c.ctx)
		}
		if !held {
			held = c.budget.holdNotification(size)
		}
		if held && len(c.notificationQueue) < cap(c.notificationQueue) {
			return nil
		}
		if expired || c.syncPeerWaits > 0 {
			if !held {
				return errByteBudgetExceeded
			}
			// The ordinary nonblocking send handles a queue that remains full.
			return nil
		}
		c.notifyCond.Wait()
	}
}

// The next handler can block. Wake the reader as soon as a slot is free.
func (c *Connection) wakeNotificationReader() {
	c.notifyMu.Lock()
	if c.notificationWaiting {
		c.notifyCond.Broadcast()
	}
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
