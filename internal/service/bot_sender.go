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

// allow reports whether the bot may still trigger a delivery in this chat.
// It charges nothing: charge does, once a delivery actually happened, so a
// Feishu redelivery or a message nobody received costs the bot nothing.
func (l *botSenderLimiter) allow(appAlias, chatAlias, sender string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneLocked(now)
	return l.windows[[3]string{appAlias, chatAlias, sender}].count < botSenderBurst
}

// charge counts one delivery the bot triggered.
func (l *botSenderLimiter) charge(appAlias, chatAlias, sender string, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneLocked(now)
	key := [3]string{appAlias, chatAlias, sender}
	window, ok := l.windows[key]
	if !ok {
		window = botSenderWindowState{start: now}
	}
	window.count++
	l.windows[key] = window
}

func (l *botSenderLimiter) pruneLocked(now time.Time) {
	if l.windows == nil {
		l.windows = make(map[[3]string]botSenderWindowState)
	}
	for key, window := range l.windows {
		if now.Sub(window.start) >= botSenderWindow {
			delete(l.windows, key)
		}
	}
}
