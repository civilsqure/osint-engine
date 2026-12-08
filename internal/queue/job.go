package queue

import (
	"encoding/json"
	"fmt"
	"time"
)

// Job represents a unit of work stored in the Redis job queue.
type Job struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	Attempt    int             `json:"attempt"`
	MaxRetries int             `json:"max_retries"`
	CreatedAt  time.Time       `json:"created_at"`
}

// ParseJob decodes a raw JSON string from Redis into a Job.
func ParseJob(raw string) (Job, error) {
	var job Job
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		return Job{}, fmt.Errorf("unmarshal job: %w", err)
	}
	if job.Type == "" {
		return Job{}, fmt.Errorf("job %q missing required field 'type'", job.ID)
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = time.Now().UTC()
	}
	return job, nil
}

// Marshal encodes the Job back into a JSON string for re-queuing or DLQ storage.
func (j Job) Marshal() (string, error) {
	b, err := json.Marshal(j)
	if err != nil {
		return "", fmt.Errorf("marshal job %q: %w", j.ID, err)
	}
	return string(b), nil
}
