package service

import (
	"sync"
	"time"
)

// A bot may trigger at most botSenderBurst deliveries per chat in any
// botSenderWindow. People are never limited here.
const (
	botSenderBurst  = 20
	botSenderWindow = time.Minute
)

// botSenderLimiter is a fixed-window counter per app, chat, and bot.
type botSenderLimiter struct {
	mu      sync.Mutex
	windows map[[3]string]botSenderWindowState
}

type botSenderWindowState struct {
	start time.Time
	count int
}

func (l *botSenderLimiter) allow(appAlias, chatAlias, sender string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.windows == nil {
		l.windows = make(map[[3]string]botSenderWindowState)
	}
	for key, window := range l.windows {
		if now.Sub(window.start) >= botSenderWindow {
			delete(l.windows, key)
		}
	}
	key := [3]string{appAlias, chatAlias, sender}
	window, ok := l.windows[key]
	if !ok {
		window = botSenderWindowState{start: now}
	}
	if window.count >= botSenderBurst {
		return false
	}
	window.count++
	l.windows[key] = window
	return true
}
