package config

import (
	"os"
	"gopkg.in/yaml.v3"
)

type Config struct {

	Kafka struct {
		BootstrapServers []string `yaml:"bootstrap_servers"`
		GroupID          string   `yaml:"group_id"`
		MainTopic        string   `yaml:"main_topic"`
		RetryTopic       string   `yaml:"retry_topic"`
		DLQTopic         string   `yaml:"dlq_topic"`

		Producer struct {
			RequiredAcks         string `yaml:"required_acks"`
			MaxRetries           int    `yaml:"max_retries"`
			Idempotent           bool   `yaml:"idempotent"`
			Compression          string `yaml:"compression"`
			ReturnSuccesses      bool   `yaml:"return_successes"`
		} `yaml:"producer"`

		Consumer struct {
			AutoOffsetReset       string `yaml:"auto_offset_reset"`
			EnableAutoCommit      bool   `yaml:"enable_auto_commit"`
			SessionTimeoutMs      int    `yaml:"session_timeout_ms"`
			MaxProcessingTimeMs   int    `yaml:"max_processing_time_ms"`
		} `yaml:"consumer"`
	} `yaml:"kafka"`

	Postgres struct {
		Host string `yaml:"host"`
		Port int    `yaml:"port"`
		User string `yaml:"user"`
		Password string `yaml:"password"`
		DBName string `yaml:"dbname"`
	} `yaml:"postgres"`

	Processing struct {
		MaxRetry int `yaml:"max_retry"`
	} `yaml:"processing"`
}

func LoadConfig(path string) (*Config, error) {

	data, err := os.ReadFile(path)

	if err != nil {
		return nil, err
	}

	var cfg Config

	err = yaml.Unmarshal(data, &cfg)

	return &cfg, err
}