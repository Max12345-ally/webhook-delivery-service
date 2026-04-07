package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	DatabaseURL       string
	ServerHost        string
	ServerPort        string
	WorkerCount       int
	DeliveryTimeout   time.Duration
	MaxRetries        int
	RetryPollInterval time.Duration
	DBMaxConns        int32
	LogLevel          string
	ChannelBufferSize int
}

func Load() Config {
	return Config{
		DatabaseURL:       envOrDefault("DATABASE_URL", "postgres://webhooks:webhooks@localhost:5432/webhooks?sslmode=disable"),
		ServerHost:        envOrDefault("SERVER_HOST", "0.0.0.0"),
		ServerPort:        envOrDefault("SERVER_PORT", "8080"),
		WorkerCount:       envIntOrDefault("WORKER_COUNT", 256),
		DeliveryTimeout:   envDurationOrDefault("DELIVERY_TIMEOUT", 10*time.Second),
		MaxRetries:        envIntOrDefault("MAX_RETRIES", 6),
		RetryPollInterval: envDurationOrDefault("RETRY_POLL_INTERVAL", 5*time.Second),
		DBMaxConns:        int32(envIntOrDefault("DB_MAX_CONNS", 50)),
		LogLevel:          envOrDefault("LOG_LEVEL", "info"),
		ChannelBufferSize: envIntOrDefault("CHANNEL_BUFFER_SIZE", 10000),
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return fallback
}

func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}
