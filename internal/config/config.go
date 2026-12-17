package config

import (
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	AppEnv        string
	MySQLDSN      string
	RedisAddr     string
	RedisPassword string
	RedisDB       int

	SMTPHost string
	SMTPPort int
	SMTPUser string
	SMTPPass string
	SMTPFrom string

	ReminderHTTPAddr          string
	ReminderGRPCAddr          string
	ReminderPollInterval      time.Duration
	ReminderBatchSize         int
	ReminderLeaseTimeout      time.Duration
	ReminderMaxAttempts       int
	ReminderBackoffBase       time.Duration
	ReminderLateGrace         time.Duration
	ReminderReconcileInterval time.Duration

	Timezone string
}

func Load() *Config {
	loadDotEnv()

	cfg := &Config{
		AppEnv:        getEnv("APP_ENV", "dev"),
		MySQLDSN:      getEnv("MYSQL_DSN", "root:root@tcp(127.0.0.1:3306)/stayclose_reminder?charset=utf8mb4&parseTime=True&loc=Asia%2FShanghai"),
		RedisAddr:     getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		RedisDB:       getEnvInt("REDIS_DB", 0),

		SMTPHost: os.Getenv("SMTP_HOST"),
		SMTPPort: getEnvInt("SMTP_PORT", 587),
		SMTPUser: os.Getenv("SMTP_USER"),
		SMTPPass: os.Getenv("SMTP_PASS"),
		SMTPFrom: os.Getenv("SMTP_FROM"),

		ReminderHTTPAddr:          getEnv("REMINDER_HTTP_ADDR", ":8081"),
		ReminderGRPCAddr:          getEnv("REMINDER_GRPC_ADDR", ":9090"),
		ReminderPollInterval:      time.Duration(getEnvInt("REMINDER_POLL_INTERVAL_SECONDS", 2)) * time.Second,
		ReminderBatchSize:         getEnvInt("REMINDER_BATCH_SIZE", 20),
		ReminderLeaseTimeout:      time.Duration(getEnvInt("REMINDER_LEASE_SECONDS", 300)) * time.Second,
		ReminderMaxAttempts:       getEnvInt("REMINDER_MAX_ATTEMPTS", 5),
		ReminderBackoffBase:       time.Duration(getEnvInt("REMINDER_BACKOFF_SECONDS", 60)) * time.Second,
		ReminderLateGrace:         time.Duration(getEnvInt("REMINDER_LATE_GRACE_SECONDS", 86400)) * time.Second,
		ReminderReconcileInterval: time.Duration(getEnvInt("REMINDER_RECONCILE_INTERVAL_SECONDS", 1800)) * time.Second,

		Timezone: getEnv("TIMEZONE", "Asia/Shanghai"),
	}

	if loc, err := time.LoadLocation(cfg.Timezone); err == nil {
		time.Local = loc
	} else {
		log.Printf("[config] 无法加载时区 %q，将使用系统默认时区: %v", cfg.Timezone, err)
	}

	return cfg
}

// loadDotEnv 支持在 stayclose-reminder 目录下直接 go run；Docker 中由 env_file 提供变量。
func loadDotEnv() {
	for _, path := range []string{".env", "../.env"} {
		if _, err := os.Stat(path); err == nil {
			_ = godotenv.Load(path)
			return
		}
	}
}

func getEnv(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func getEnvInt(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		log.Printf("[config] 环境变量 %s=%q 不是合法整数，回退为 %d", key, value, fallback)
		return fallback
	}
	return parsed
}
