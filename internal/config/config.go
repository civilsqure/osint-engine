package config

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime settings loaded from environment variables and an external .env file.
type Config struct {
	AppEnv            string
	RedisAddr         string
	RedisPassword     string
	RedisDB           int
	RedisTLS          bool
	PubSubChannel     string
	QueueKey          string
	ProcessingKey     string
	DLQKey            string
	PluginsKey        string
	ControlAddr       string
	AdminToken        string
	WorkerCount       int
	JobTimeout        time.Duration
	HTTPTimeout       time.Duration
	DrainPollInterval time.Duration
}

// Load reads configuration from ENV_FILE (or ".env" when unset) and overlays OS environment variables.
// All configuration keys must be explicitly provided via the env file or OS environment; no defaults are hardcoded.
func Load() (Config, error) {
	envFile, ok := os.LookupEnv("ENV_FILE")
	if !ok || strings.TrimSpace(envFile) == "" {
		envFile = ".env"
	}

	fileVars, err := parseEnvFile(envFile)
	if err != nil {
		return Config{}, err
	}

	require := func(key string) (string, error) {
		if v, exists := os.LookupEnv(key); exists {
			return v, nil
		}
		if v, exists := fileVars[key]; exists {
			return v, nil
		}
		return "", fmt.Errorf("missing required configuration key: %s", key)
	}

	requireNonEmpty := func(key string) (string, error) {
		v, err := require(key)
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(v) == "" {
			return "", fmt.Errorf("configuration key %s must not be empty", key)
		}
		return v, nil
	}

	appEnv, err := requireNonEmpty("APP_ENV")
	if err != nil {
		return Config{}, err
	}
	redisAddr, err := requireNonEmpty("REDIS_ADDR")
	if err != nil {
		return Config{}, err
	}
	redisPassword, err := require("REDIS_PASSWORD")
	if err != nil {
		return Config{}, err
	}
	redisDBRaw, err := requireNonEmpty("REDIS_DB")
	if err != nil {
		return Config{}, err
	}
	redisDB, err := parseInt(redisDBRaw, "REDIS_DB")
	if err != nil {
		return Config{}, err
	}
	redisTLSRaw, err := requireNonEmpty("REDIS_TLS")
	if err != nil {
		return Config{}, err
	}
	redisTLS, err := parseBool(redisTLSRaw, "REDIS_TLS")
	if err != nil {
		return Config{}, err
	}
	pubSubChannel, err := requireNonEmpty("PUBSUB_CHANNEL")
	if err != nil {
		return Config{}, err
	}
	queueKey, err := requireNonEmpty("QUEUE_KEY")
	if err != nil {
		return Config{}, err
	}
	processingKey, err := requireNonEmpty("PROCESSING_KEY")
	if err != nil {
		return Config{}, err
	}
	dlqKey, err := requireNonEmpty("DLQ_KEY")
	if err != nil {
		return Config{}, err
	}
	pluginsKey, err := requireNonEmpty("PLUGINS_KEY")
	if err != nil {
		return Config{}, err
	}
	controlAddr, err := requireNonEmpty("CONTROL_ADDR")
	if err != nil {
		return Config{}, err
	}
	adminToken, err := requireNonEmpty("ADMIN_TOKEN")
	if err != nil {
		return Config{}, err
	}
	workerCountRaw, err := requireNonEmpty("WORKER_COUNT")
	if err != nil {
		return Config{}, err
	}
	workerCount, err := parseInt(workerCountRaw, "WORKER_COUNT")
	if err != nil {
		return Config{}, err
	}
	if workerCount < 1 {
		return Config{}, fmt.Errorf("WORKER_COUNT must be >= 1, got %d", workerCount)
	}
	jobTimeoutRaw, err := requireNonEmpty("JOB_TIMEOUT")
	if err != nil {
		return Config{}, err
	}
	jobTimeout, err := parseDuration(jobTimeoutRaw, "JOB_TIMEOUT")
	if err != nil {
		return Config{}, err
	}
	httpTimeoutRaw, err := requireNonEmpty("HTTP_TIMEOUT")
	if err != nil {
		return Config{}, err
	}
	httpTimeout, err := parseDuration(httpTimeoutRaw, "HTTP_TIMEOUT")
	if err != nil {
		return Config{}, err
	}
	drainPollRaw, err := requireNonEmpty("DRAIN_POLL_INTERVAL")
	if err != nil {
		return Config{}, err
	}
	drainPollInterval, err := parseDuration(drainPollRaw, "DRAIN_POLL_INTERVAL")
	if err != nil {
		return Config{}, err
	}

	return Config{
		AppEnv:            appEnv,
		RedisAddr:         redisAddr,
		RedisPassword:     redisPassword,
		RedisDB:           redisDB,
		RedisTLS:          redisTLS,
		PubSubChannel:     pubSubChannel,
		QueueKey:          queueKey,
		ProcessingKey:     processingKey,
		DLQKey:            dlqKey,
		PluginsKey:        pluginsKey,
		ControlAddr:       controlAddr,
		AdminToken:        adminToken,
		WorkerCount:       workerCount,
		JobTimeout:        jobTimeout,
		HTTPTimeout:       httpTimeout,
		DrainPollInterval: drainPollInterval,
	}, nil
}

func parseEnvFile(path string) (map[string]string, error) {
	vars := make(map[string]string)

	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return vars, nil
		}
		return nil, fmt.Errorf("open env file %q: %w", path, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")

		idx := strings.IndexByte(line, '=')
		if idx <= 0 {
			return nil, fmt.Errorf("invalid env line %d in %q", lineNum, path)
		}

		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])
		val = unquoteEnvValue(val)
		vars[key] = val
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read env file %q: %w", path, err)
	}
	return vars, nil
}

func unquoteEnvValue(val string) string {
	if len(val) >= 2 {
		if (val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'') {
			return val[1 : len(val)-1]
		}
	}
	if idx := strings.Index(val, " #"); idx != -1 {
		return strings.TrimSpace(val[:idx])
	}
	return val
}

func parseInt(raw, key string) (int, error) {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s (%q): %w", key, raw, err)
	}
	return v, nil
}

func parseBool(raw, key string) (bool, error) {
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, fmt.Errorf("invalid boolean for %s (%q): %w", key, raw, err)
	}
	return v, nil
}

func parseDuration(raw, key string) (time.Duration, error) {
	v, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid duration for %s (%q): %w", key, raw, err)
	}
	return v, nil
}
