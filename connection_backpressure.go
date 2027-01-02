package acp

import (
	"context"
	"fmt"
	"time"
)

// WithNotificationBackpressure lets the reader wait for bytes or a queue slot.
// During the wait, the reader cannot process later messages, including cancellation.
// A single notification larger than the budget closes the connection immediately.
// A five-second stall closes the connection. So does a synchronous request
// from the running handler that needs a peer response during a stall.
func WithNotificationBackpressure() ConnectionOption {
	return WithNotificationBackpressureContext(context.Background(), notificationQueueDrainTimeout)
}

// WithNotificationBackpressureContext enables backpressure with a positive
// time limit for each stall. Each completed handler restarts the byte wait.
// A synchronous peer wait from the running handler or cancellation of ctx
// interrupts the wait immediately.
// Use the transport lifetime. Close the transport to interrupt Read or Write.
func WithNotificationBackpressureContext(ctx context.Context, stallLimit time.Duration) ConnectionOption {
	if ctx == nil || stallLimit <= 0 {
		panic("acp: notification backpressure requires a context and a positive time limit")
	}
	return func(cfg *connectionConfig) {
		cfg.notificationBackpressure = ctx
		cfg.notificationStallLimit = stallLimit
	}
}

var errNotificationByteStall = fmt.Errorf("notification handlers stopped releasing bytes: %w", errByteBudgetExceeded)

// The sole reader retries the reservation under notifyMu. Handler completion
// releases the bytes before it signals notifyCond. A large frame can require
// several completions. Unrelated broadcasts must not extend the deadline.
func (c *Connection) waitForNotificationBytes(size int) error {
	ctx := c.notificationBackpressure
	if ctx == nil || size > c.budget.maxBytes {
		return errByteBudgetExceeded
	}
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	c.notificationWaiting = true
	defer func() { c.notificationWaiting = false }()
	stop := context.AfterFunc(ctx, c.wakeNotificationReader)
	defer stop()
	completed := c.completedNotificationSeq
	deadline := time.Now().Add(c.notificationStallLimit)
	for {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		if cause := context.Cause(c.ctx); cause != nil {
			return cause
		}
		if c.budget.holdNotification(size) {
			return nil
		}
		if c.syncPeerWaits > 0 {
			return errByteBudgetExceeded
		}
		if completed != c.completedNotificationSeq {
			completed = c.completedNotificationSeq
			deadline = time.Now().Add(c.notificationStallLimit)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return errNotificationByteStall
		}
		timer := time.AfterFunc(remaining, c.wakeNotificationReader)
		c.notifyCond.Wait()
		timer.Stop()
	}
}

// The caller holds notifyMu. A dequeue frees a slot before the next handler starts.
func (c *Connection) waitForNotificationSlot() {
	c.notificationHighWater = cap(c.notificationQueue)
	c.notificationWaiting = true
	defer func() { c.notificationWaiting = false }()
	expired := false
	expire := func() {
		c.notifyMu.Lock()
		expired = true
		c.notifyCond.Broadcast()
		c.notifyMu.Unlock()
	}
	stop := context.AfterFunc(c.notificationBackpressure, expire)
	defer stop()
	timer := time.AfterFunc(c.notificationStallLimit, expire)
	defer timer.Stop()
	for !expired && len(c.notificationQueue) == cap(c.notificationQueue) && c.syncPeerWaits == 0 {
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
