package server

import (
	"sort"
	"sync"

	"github.com/sharp-boy799/mintkv/internal/resp"
)

// PubSub fans PUBLISHed messages out to subscribed connections.
type PubSub struct {
	mu       sync.RWMutex
	channels map[string]map[*client]struct{}
}

func NewPubSub() *PubSub { return &PubSub{channels: make(map[string]map[*client]struct{})} }

func (p *PubSub) Subscribe(c *client, ch string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.channels[ch] == nil {
		p.channels[ch] = make(map[*client]struct{})
	}
	p.channels[ch][c] = struct{}{}
	c.subs[ch] = struct{}{}
	return len(c.subs)
}

func (p *PubSub) Unsubscribe(c *client, ch string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if subs := p.channels[ch]; subs != nil {
		delete(subs, c)
		if len(subs) == 0 {
			delete(p.channels, ch)
		}
	}
	delete(c.subs, ch)
	return len(c.subs)
}

func (p *PubSub) UnsubscribeAll(c *client) {
	for _, ch := range p.subscribed(c) {
		p.Unsubscribe(c, ch)
	}
}

func (p *PubSub) subscribed(c *client) []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]string, 0, len(c.subs))
	for ch := range c.subs {
		out = append(out, ch)
	}
	sort.Strings(out)
	return out
}

// Publish delivers msg to every subscriber of ch and returns how many received it.
// The publisher already holds its own write lock, so a client that publishes to a
// channel it is subscribed to would deadlock; subscribed clients can't PUBLISH
// (Redis forbids it too), which rules that case out.
func (p *PubSub) Publish(ch string, msg []byte) int {
	p.mu.RLock()
	targets := make([]*client, 0, len(p.channels[ch]))
	for c := range p.channels[ch] {
		targets = append(targets, c)
	}
	p.mu.RUnlock()
	for _, c := range targets {
		c.send(func(w *resp.Writer) {
			w.ArrayHeader(3)
			w.BulkString("message")
			w.BulkString(ch)
			w.Bulk(msg)
		})
	}
	return len(targets)
}
