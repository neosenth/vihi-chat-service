package streaming

import (
	"sync"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
)

type Client struct {
	ID     string
	Send   chan *chatv1.ChatEvent
	UserID string
}

type Hub struct {
	clients map[string]*Client
	mutex   sync.RWMutex
}

func NewHub() *Hub {
	return &Hub{
		clients: make(map[string]*Client),
	}
}

// Register registers a stream client and returns it.
//
// IMPORTANT: This does not start any goroutine or write to the Connect stream.
// The handler that owns the Connect stream must do all writes and must ensure
// no writes happen after the handler returns.
func (h *Hub) Register(clientID string, userID string) *Client {
	client := &Client{
		ID:     clientID,
		Send:   make(chan *chatv1.ChatEvent, 256),
		UserID: userID,
	}

	h.mutex.Lock()
	h.clients[client.ID] = client
	h.mutex.Unlock()
	return client
}

func (h *Hub) Unregister(clientID string) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	if client, ok := h.clients[clientID]; ok {
		delete(h.clients, clientID)
		close(client.Send)
	}
}

func (h *Hub) Broadcast(event *chatv1.ChatEvent) {
	h.mutex.RLock()
	defer h.mutex.RUnlock()
	for _, client := range h.clients {
		select {
		case client.Send <- event:
		default:
		}
	}
}

func (h *Hub) SendToUser(userID string, event *chatv1.ChatEvent) {
	h.mutex.RLock()
	defer h.mutex.RUnlock()

	for _, client := range h.clients {
		if client.UserID == userID {
			select {
			case client.Send <- event:
			default:
			}
		}
	}
}

// IsOnline reports whether the given user currently has at least one active stream client.
func (h *Hub) IsOnline(userID string) bool {
	h.mutex.RLock()
	defer h.mutex.RUnlock()

	for _, client := range h.clients {
		if client.UserID == userID {
			return true
		}
	}
	return false
}

// OnlineUserIDs returns the distinct set of user IDs with active stream clients.
func (h *Hub) OnlineUserIDs() []string {
	h.mutex.RLock()
	defer h.mutex.RUnlock()

	seen := make(map[string]struct{}, len(h.clients))
	for _, client := range h.clients {
		if client.UserID == "" {
			continue
		}
		seen[client.UserID] = struct{}{}
	}

	out := make([]string, 0, len(seen))
	for uid := range seen {
		out = append(out, uid)
	}
	return out
}
