package streaming

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"time"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
	"google.golang.org/protobuf/proto"
)

// hubPayload is the Redis message format: broadcast flag or user IDs, plus base64-encoded ChatEvent.
type hubPayload struct {
	Broadcast bool     `json:"b"`
	UserIDs   []string `json:"u,omitempty"`
	EventB64  string   `json:"e"`
}

// HubBridge publishes hub events to Redis and runs a subscriber that delivers received events to the local hub.
// All replicas subscribe to the same channel; the publisher also receives its own message and delivers locally.
type HubBridge struct {
	redis   *redis.Client
	hub     *Hub
	channel string
}

// NewHubBridge creates a bridge that uses the given Redis client, local hub, and channel name.
func NewHubBridge(redisClient *redis.Client, hub *Hub, channel string) *HubBridge {
	return &HubBridge{
		redis:   redisClient,
		hub:     hub,
		channel: channel,
	}
}

// PublishBroadcast publishes the event to Redis as a broadcast; all subscribers will call hub.Broadcast.
func (b *HubBridge) PublishBroadcast(ctx context.Context, event *chatv1.ChatEvent) {
	if event == nil {
		return
	}
	payload, err := b.encodePayload(true, nil, event)
	if err != nil {
		log.Warn().Err(err).Msg("hub bridge: encode broadcast payload")
		return
	}
	if err := b.redis.Publish(ctx, b.channel, payload).Err(); err != nil {
		log.Warn().Err(err).Str("channel", b.channel).Msg("hub bridge: publish broadcast")
	}
}

// PublishToUsers publishes the event to Redis for the given user IDs; each subscriber will call hub.SendToUser for each ID.
// If userIDs is empty, this is a no-op.
func (b *HubBridge) PublishToUsers(ctx context.Context, userIDs []string, event *chatv1.ChatEvent) {
	if event == nil || len(userIDs) == 0 {
		return
	}
	payload, err := b.encodePayload(false, userIDs, event)
	if err != nil {
		log.Warn().Err(err).Msg("hub bridge: encode targeted payload")
		return
	}
	if err := b.redis.Publish(ctx, b.channel, payload).Err(); err != nil {
		log.Warn().Err(err).Str("channel", b.channel).Msg("hub bridge: publish to users")
	}
}

func (b *HubBridge) encodePayload(broadcast bool, userIDs []string, event *chatv1.ChatEvent) (string, error) {
	raw, err := proto.Marshal(event)
	if err != nil {
		return "", err
	}
	p := hubPayload{
		Broadcast: broadcast,
		UserIDs:   userIDs,
		EventB64:  base64.StdEncoding.EncodeToString(raw),
	}
	bytes, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(bytes), nil
}

// Run subscribes to the bridge channel and delivers received messages to the local hub.
// It blocks until ctx is cancelled. Call in a goroutine. On connection loss, re-subscribes with backoff.
func (b *HubBridge) Run(ctx context.Context) {
	backoff := time.Second
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		pubsub := b.redis.Subscribe(ctx, b.channel)
		ch := pubsub.Channel()
		backoff = time.Second

		for {
			select {
			case <-ctx.Done():
				_ = pubsub.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					log.Warn().Str("channel", b.channel).Msg("hub bridge: channel closed, re-subscribing")
					_ = pubsub.Close()
					goto resub
				}
				if msg == nil {
					continue
				}
				event, err := b.decodePayload(msg.Payload)
				if err != nil {
					log.Warn().Err(err).Str("payload", msg.Payload).Msg("hub bridge: decode payload")
					continue
				}
				if event.Broadcast {
					b.hub.Broadcast(event.Event)
				} else {
					for _, uid := range event.UserIDs {
						b.hub.SendToUser(uid, event.Event)
					}
				}
			}
		}
	resub:
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			if backoff < 30*time.Second {
				backoff *= 2
			}
		}
	}
}

type decodedEvent struct {
	Broadcast bool
	UserIDs   []string
	Event     *chatv1.ChatEvent
}

func (b *HubBridge) decodePayload(payload string) (*decodedEvent, error) {
	var p hubPayload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		return nil, err
	}
	raw, err := base64.StdEncoding.DecodeString(p.EventB64)
	if err != nil {
		return nil, err
	}
	event := &chatv1.ChatEvent{}
	if err := proto.Unmarshal(raw, event); err != nil {
		return nil, err
	}
	return &decodedEvent{
		Broadcast: p.Broadcast,
		UserIDs:   p.UserIDs,
		Event:     event,
	}, nil
}
