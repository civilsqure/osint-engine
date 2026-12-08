package plugin

import (
	"context"
	"encoding/json"
	"fmt"

	goredis "github.com/redis/go-redis/v9"
)

// Store persists registered plugin manifests across engine restarts.
type Store interface {
	Save(ctx context.Context, m Manifest) error
	Delete(ctx context.Context, name string) (bool, error)
	ListAll(ctx context.Context) ([]Manifest, error)
}

// RedisStore stores plugin manifests in a Redis Hash.
type RedisStore struct {
	client *goredis.Client
	key    string
}

func NewRedisStore(client *goredis.Client, key string) *RedisStore {
	return &RedisStore{client: client, key: key}
}

func (s *RedisStore) Save(ctx context.Context, m Manifest) error {
	encoded, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("marshal manifest %q: %w", m.Name, err)
	}
	if err := s.client.HSet(ctx, s.key, m.Name, string(encoded)).Err(); err != nil {
		return fmt.Errorf("save manifest %q to redis: %w", m.Name, err)
	}
	return nil
}

func (s *RedisStore) Delete(ctx context.Context, name string) (bool, error) {
	removed, err := s.client.HDel(ctx, s.key, name).Result()
	if err != nil {
		return false, fmt.Errorf("delete manifest %q from redis: %w", name, err)
	}
	return removed > 0, nil
}

func (s *RedisStore) ListAll(ctx context.Context) ([]Manifest, error) {
	rawMap, err := s.client.HGetAll(ctx, s.key).Result()
	if err != nil {
		return nil, fmt.Errorf("list manifests from redis: %w", err)
	}

	manifests := make([]Manifest, 0, len(rawMap))
	for name, raw := range rawMap {
		var m Manifest
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			return nil, fmt.Errorf("unmarshal manifest %q: %w", name, err)
		}
		manifests = append(manifests, m)
	}
	return manifests, nil
}
