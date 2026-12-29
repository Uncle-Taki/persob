package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/redis/go-redis/v9"
)

type Producer struct {
	client    *Client
	streamKey string
}

func NewProducer(client *Client, streamKey string) *Producer {
	return &Producer{
		client:    client,
		streamKey: streamKey,
	}
}

type StreamPayload struct {
	Message           *domain.TelegramMessage `json:"message,omitempty"`
	TelegramChatID    int64                   `json:"telegram_chat_id"`
	TelegramMessageID int64                   `json:"telegram_message_id"`
	ChatTitle         string                  `json:"chat_title,omitempty"`
	ChatUsername      string                  `json:"chat_username,omitempty"`
	SenderID          int64                   `json:"sender_id"`
	SenderUsername    string                  `json:"sender_username,omitempty"`
	SenderDisplayName string                  `json:"sender_display_name,omitempty"`
	MessageText       string                  `json:"message_text"`
	MessageDate       time.Time               `json:"message_date"`
	ReceivedAt        time.Time               `json:"received_at"`
}

func (p *Producer) PublishMessage(ctx context.Context, msg *domain.TelegramMessage) (string, error) {
	payload := StreamPayload{
		Message:           msg,
		TelegramChatID:    msg.TelegramChatID,
		TelegramMessageID: msg.TelegramMessageID,
		ChatTitle:         msg.ChatTitle,
		ChatUsername:      msg.ChatUsername,
		SenderID:          msg.SenderID,
		SenderUsername:    msg.SenderUsername,
		SenderDisplayName: msg.SenderDisplayName,
		MessageText:       msg.MessageText,
		MessageDate:       msg.MessageDate,
		ReceivedAt:        msg.ReceivedAt,
	}

	data, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal stream payload: %w", err)
	}

	res, err := p.client.Rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: p.streamKey,
		Values: map[string]interface{}{
			"payload": data,
			"chat_id": msg.TelegramChatID,
			"msg_id":  msg.TelegramMessageID,
		},
	}).Result()
	if err != nil {
		return "", fmt.Errorf("xadd message to stream: %w", err)
	}

	return res, nil
}

// PublishMessageOnce makes an explicit recovery replay idempotent across a
// crash after Redis publication but before Mongo records the stream ID.
func (p *Producer) PublishMessageOnce(ctx context.Context, msg *domain.TelegramMessage, token string) (string, error) {
	payload := StreamPayload{
		Message: msg, TelegramChatID: msg.TelegramChatID, TelegramMessageID: msg.TelegramMessageID,
		ChatTitle: msg.ChatTitle, ChatUsername: msg.ChatUsername, SenderID: msg.SenderID,
		SenderUsername: msg.SenderUsername, SenderDisplayName: msg.SenderDisplayName,
		MessageText: msg.MessageText, MessageDate: msg.MessageDate, ReceivedAt: msg.ReceivedAt,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal replay payload: %w", err)
	}
	dedupeKey := p.streamKey + ":replay:" + token
	script := redis.NewScript(`
		local existing = redis.call('GET', KEYS[1])
		if existing then
			local alive = redis.call('XRANGE', KEYS[2], existing, existing, 'COUNT', 1)
			if #alive > 0 then return existing end
		end
		local id = redis.call('XADD', KEYS[2], '*', 'payload', ARGV[1], 'chat_id', ARGV[2], 'msg_id', ARGV[3])
		redis.call('SET', KEYS[1], id)
		return id
	`)
	result, err := script.Run(ctx, p.client.Rdb, []string{dedupeKey, p.streamKey}, data,
		msg.TelegramChatID, msg.TelegramMessageID).Text()
	if err != nil {
		return "", fmt.Errorf("publish replay to stream: %w", err)
	}
	return result, nil
}
