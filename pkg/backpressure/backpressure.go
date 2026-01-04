package backpressure

import (
	"streamflow/pkg/event"
	"time"
)

// RateLimiter implements backpressure
type RateLimiter struct {
	maxRate   int           // events per second
	burstSize int           // max burst
	tokens    chan struct{} // token bucket
	stopCh    chan struct{}
}

func NewRateLimiter(maxRate, burstSize int) *RateLimiter {
	rl := &RateLimiter{
		maxRate:   maxRate,
		burstSize: burstSize,
		tokens:    make(chan struct{}, burstSize),
		stopCh:    make(chan struct{}),
	}

	// Fill bucket initially
	for i := 0; i < burstSize; i++ {
		rl.tokens <- struct{}{}
	}

	// Refill tokens periodically
	go rl.refill()

	return rl
}

func (rl *RateLimiter) refill() {
	ticker := time.NewTicker(time.Second / time.Duration(rl.maxRate))
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			select {
			case rl.tokens <- struct{}{}:
			default:
				// Bucket full
			}
		case <-rl.stopCh:
			return
		}
	}
}

func (rl *RateLimiter) Allow() bool {
	select {
	case <-rl.tokens:
		return true
	default:
		return false
	}
}

func (rl *RateLimiter) Wait() {
	<-rl.tokens
}

func (rl *RateLimiter) Stop() {
	close(rl.stopCh)
}

// BufferedChannel with backpressure
type BufferedChannel struct {
	ch      chan *event.Event
	limiter *RateLimiter
}

func NewBufferedChannel(size int, maxRate int) *BufferedChannel {
	return &BufferedChannel{
		ch:      make(chan *event.Event, size),
		limiter: NewRateLimiter(maxRate, size),
	}
}

func (bc *BufferedChannel) Send(evt *event.Event) {
	bc.limiter.Wait() // Block if rate exceeded
	bc.ch <- evt
}

func (bc *BufferedChannel) Receive() <-chan *event.Event {
	return bc.ch
}

func (bc *BufferedChannel) Close() {
	bc.limiter.Stop()
	close(bc.ch)
}

