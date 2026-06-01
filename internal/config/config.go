package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	Server   ServerConfig   `mapstructure:"server"`
	MySQL    MySQLConfig    `mapstructure:"mysql"`
	Redis    RedisConfig    `mapstructure:"redis"`
	Worker   WorkerConfig   `mapstructure:"worker"`
	Storage  StorageConfig  `mapstructure:"storage"`
	Upstream UpstreamConfig `mapstructure:"upstream"`
	Reaper   ReaperConfig   `mapstructure:"reaper"`
	Callback CallbackConfig `mapstructure:"callback"`
	Secret   SecretConfig   `mapstructure:"secret"`
	Admin    AdminConfig    `mapstructure:"admin"`
	Log      LogConfig      `mapstructure:"log"`
}

type ServerConfig struct {
	Addr         string        `mapstructure:"addr"`
	ReadTimeout  time.Duration `mapstructure:"read_timeout"`
	WriteTimeout time.Duration `mapstructure:"write_timeout"`
}

type MySQLConfig struct {
	DSN          string `mapstructure:"dsn"`
	MaxOpenConns int    `mapstructure:"max_open_conns"`
	MaxIdleConns int    `mapstructure:"max_idle_conns"`
}

type RedisConfig struct {
	Addr     string `mapstructure:"addr"`
	DB       int    `mapstructure:"db"`
	Password string `mapstructure:"password"`
}

type WorkerConfig struct {
	PoolSize        int           `mapstructure:"pool_size"`
	UpstreamTimeout time.Duration `mapstructure:"upstream_timeout"`
	RetryMax        int           `mapstructure:"retry_max"`
}

type StorageConfig struct {
	Local LocalStorageConfig `mapstructure:"local"`
}

type LocalStorageConfig struct {
	BaseDir       string `mapstructure:"base_dir"`
	FileURLPrefix string `mapstructure:"file_url_prefix"`
	RetentionDays int    `mapstructure:"retention_days"`
}

type UpstreamConfig struct {
	BaseURL          string `mapstructure:"base_url"`
	ConcurrencyLimit int    `mapstructure:"concurrency_limit"`
}

type ReaperConfig struct {
	PendingTimeout time.Duration `mapstructure:"pending_timeout"`
	PELTimeout     time.Duration `mapstructure:"pel_timeout"`
}

// CallbackConfig controls the pool of workers that POST callbacks back to
// user-supplied URLs.
type CallbackConfig struct {
	PoolSize int `mapstructure:"pool_size"`
}

// SecretConfig holds at-rest encryption keys. Key is the AES key for
// callback_secret column encryption: base64-encoded 16/24/32 raw bytes,
// or empty to fall back to plaintext storage in dev/test. The wiring
// layer is responsible for warning when running without a key.
type SecretConfig struct {
	Key string `mapstructure:"key"`
}

type AdminConfig struct {
	Username      string `mapstructure:"username"`
	Password      string `mapstructure:"password"`
	SessionSecret string `mapstructure:"session_secret"`
	StaticDir     string `mapstructure:"static_dir"`
}

type LogConfig struct {
	Level string `mapstructure:"level"`
}

func Load(path string) (*Config, error) {
	v := viper.New()
	v.SetConfigFile(path)
	v.SetEnvPrefix("IMAGE2")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}
	return &cfg, nil
}
