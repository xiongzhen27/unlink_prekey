package config

import (
	"fmt"
	"net/url"
	"os"

	"github.com/BurntSushi/toml"
)

type Config struct {
	Server ServerConfig `toml:"server"`
	Mongo  MongoConfig  `toml:"mongo"`
}

type ServerConfig struct {
	Port int    `toml:"port"`
	Mode string `toml:"mode"`
}

type MongoConfig struct {
	Host       string `toml:"host"`
	Port       int    `toml:"port"`
	Username   string `toml:"username"`
	Password   string `toml:"password"`
	Database   string `toml:"database"`
	AuthSource string `toml:"auth_source"`
}

func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			Port: 8080,
			Mode: "release",
		},
		Mongo: MongoConfig{
			Host:       "localhost",
			Port:       27017,
			Database:   "unlink_prekey",
			AuthSource: "admin",
		},
	}
}

func Load(path string) (*Config, error) {
	cfg := DefaultConfig()

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file failed: %w", err)
	}

	if err := toml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config file failed: %w", err)
	}

	return cfg, nil
}

// URI 根据配置字段拼接 MongoDB 连接串
func (m *MongoConfig) URI() string {
	host := fmt.Sprintf("%s:%d", m.Host, m.Port)
	if m.Username != "" && m.Password != "" {
		return fmt.Sprintf("mongodb://%s:%s@%s/?authSource=%s",
			url.QueryEscape(m.Username), url.QueryEscape(m.Password), host, m.AuthSource)
	}
	return fmt.Sprintf("mongodb://%s", host)
}
