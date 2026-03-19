package config

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// 全局配置变量
var globalConfig *Config

// Config 配置结构
type Config struct {
	Server ServerConfig `json:"server"`
	Redis  RedisConfig  `json:"redis"`
	Kafka  KafkaConfig  `json:"kafka"`
	MySQL  MySQLConfig  `json:"mysql"`
	Etcd   EtcdConfig   `json:"etcd"`
}

type ServerConfig struct {
	Port int `json:"port"`
}

type RedisConfig struct {
	Addr         string        `json:"addr"`
	Password     string        `json:"password"`
	DB           int           `json:"db"`
	PoolSize     int           `json:"pool_size"`
	MinIdleConns int           `json:"min_idle_conns"`
	MaxRetries   int           `json:"max_retries"`
	DialTimeout  time.Duration `json:"dial_timeout"`
	ReadTimeout  time.Duration `json:"read_timeout"`
	WriteTimeout time.Duration `json:"write_timeout"`
}

type KafkaProducerConfig struct {
	Topic             string        `json:"topic"`
	RequiredAcks      int           `json:"required_acks"`
	Timeout           time.Duration `json:"timeout"`
	MaxRetries        int           `json:"max_retries"`
	BatchSize         int           `json:"batch_size"`
	FlushFrequency    time.Duration `json:"flush_frequency"`
	ChannelBufferSize int           `json:"channel_buffer_size"`
	Compression       string        `json:"compression"`
}

type KafkaConsumerConfig struct {
	Topic             string        `json:"topic"`
	GroupID           string        `json:"group_id"`
	Workers           int           `json:"workers"`
	MaxRetry          int           `json:"max_retry"`
	SessionTimeout    time.Duration `json:"session_timeout"`
	HeartbeatInterval time.Duration `json:"heartbeat_interval"`
	MaxProcessingTime time.Duration `json:"max_processing_time"`
	InitialOffset     string        `json:"initial_offset"`
	IsolationLevel    string        `json:"isolation_level"`
}

type KafkaConfig struct {
	Brokers  []string            `json:"brokers"`
	Version  string              `json:"version"`
	Producer KafkaProducerConfig `json:"producer"`
	Consumer KafkaConsumerConfig `json:"consumer"`
}

type MySQLConfig struct {
	Host            string        `json:"host"`
	Port            int           `json:"port"`
	User            string        `json:"user"`
	Password        string        `json:"password"`
	Database        string        `json:"database"`
	Charset         string        `json:"charset"`
	ParseTime       bool          `json:"parse_time"`
	Loc             string        `json:"loc"`
	MaxOpenConns    int           `json:"max_open_conns"`
	MaxIdleConns    int           `json:"max_idle_conns"`
	ConnMaxLifetime time.Duration `json:"conn_max_lifetime"`
	ConnMaxIdleTime time.Duration `json:"conn_max_idle_time"`
}

type EtcdConfig struct {
	Endpoints   []string      `json:"endpoints"`
	Username    string        `json:"username"`
	Password    string        `json:"password"`
	DialTimeout time.Duration `json:"dial_timeout"`
	RootPath    string        `json:"root_path"`
}

// GetConfig 获取全局配置 ⭐ 新增
func GetConfig() *Config {
	return globalConfig
}

// LoadFromEtcd 从 etcd 加载所有配置
func LoadFromEtcd(ctx context.Context, endpoints []string, rootPath string) (*Config, error) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("连接 etcd 失败: %w", err)
	}
	defer client.Close()

	cfg := &Config{
		Server: ServerConfig{
			Port: 50051,
		},
		Etcd: EtcdConfig{
			Endpoints:   endpoints,
			DialTimeout: 5 * time.Second,
			RootPath:    rootPath,
		},
	}

	// 读取各配置项
	if err := readJSON(ctx, client, rootPath+"/server", &cfg.Server); err != nil {
		log.Printf("警告：未找到 server 配置，使用默认值: %v", err)
	}
	if err := readJSON(ctx, client, rootPath+"/redis", &cfg.Redis); err != nil {
		log.Printf("警告：未找到 redis 配置，使用默认值: %v", err)
	}
	if err := readJSON(ctx, client, rootPath+"/kafka", &cfg.Kafka); err != nil {
		log.Printf("警告：未找到 kafka 配置，使用默认值: %v", err)
	}
	if err := readJSON(ctx, client, rootPath+"/kafka/producer", &cfg.Kafka.Producer); err != nil {
		log.Printf("警告：未找到 kafka/producer 配置，使用默认值: %v", err)
	}
	if err := readJSON(ctx, client, rootPath+"/kafka/consumer", &cfg.Kafka.Consumer); err != nil {
		log.Printf("警告：未找到 kafka/consumer 配置，使用默认值: %v", err)
	}
	if err := readJSON(ctx, client, rootPath+"/mysql", &cfg.MySQL); err != nil {
		log.Printf("警告：未找到 mysql 配置，使用默认值: %v", err)
	}

	// 验证必填字段
	if cfg.Kafka.Producer.Topic == "" {
		return nil, fmt.Errorf("etcd 中缺少必填配置: %s/kafka/producer.topic", rootPath)
	}
	if len(cfg.Kafka.Brokers) == 0 {
		return nil, fmt.Errorf("etcd 中缺少必填配置: %s/kafka.brokers", rootPath)
	}
	if cfg.Redis.Addr == "" {
		return nil, fmt.Errorf("etcd 中缺少必填配置: %s/redis.addr", rootPath)
	}
	if cfg.MySQL.Host == "" {
		return nil, fmt.Errorf("etcd 中缺少必填配置: %s/mysql.host", rootPath)
	}

	// ⭐ 设置全局配置
	globalConfig = cfg

	log.Printf("✅ 配置从 etcd 加载成功: Topic=%s, Brokers=%v", cfg.Kafka.Producer.Topic, cfg.Kafka.Brokers)
	return cfg, nil
}

func readJSON(ctx context.Context, client *clientv3.Client, key string, target interface{}) error {
	resp, err := client.Get(ctx, key)
	if err != nil {
		return err
	}
	if len(resp.Kvs) == 0 {
		return fmt.Errorf("key not found: %s", key)
	}
	return json.Unmarshal(resp.Kvs[0].Value, target)
}

// GetDefaultConfig 返回默认配置（用于写入 etcd）
func GetDefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			Port: 50051,
		},
		Redis: RedisConfig{
			Addr:         "localhost:6379",
			Password:     "",
			DB:           0,
			PoolSize:     100,
			MinIdleConns: 10,
			MaxRetries:   3,
			DialTimeout:  5 * time.Second,
			ReadTimeout:  3 * time.Second,
			WriteTimeout: 3 * time.Second,
		},
		Kafka: KafkaConfig{
			Brokers: []string{"localhost:9092"},
			Version: "2.8.0",
			Producer: KafkaProducerConfig{
				Topic:             "seckill_order_topic",
				RequiredAcks:      1,
				Timeout:           5 * time.Second,
				MaxRetries:        3,
				BatchSize:         100,
				FlushFrequency:    1 * time.Second,
				ChannelBufferSize: 256,
			},
			Consumer: KafkaConsumerConfig{
				Topic:             "seckill_order_topic",
				GroupID:           "seckill-service-group",
				Workers:           10,
				MaxRetry:          3,
				SessionTimeout:    10 * time.Second,
				HeartbeatInterval: 3 * time.Second,
				MaxProcessingTime: 100 * time.Millisecond,
				InitialOffset:     "newest",
				IsolationLevel:    "read_uncommitted",
			},
		},
		MySQL: MySQLConfig{
			Host:            "127.0.0.1",
			Port:            3306,
			User:            "root",
			Password:        "",
			Database:        "seckill",
			Charset:         "utf8mb4",
			ParseTime:       true,
			Loc:             "Local",
			MaxOpenConns:    50,
			MaxIdleConns:    10,
			ConnMaxLifetime: 30 * time.Minute,
			ConnMaxIdleTime: 10 * time.Minute,
		},
		Etcd: EtcdConfig{
			Endpoints:   []string{"127.0.0.1:2379"},
			DialTimeout: 5 * time.Second,
			RootPath:    "seckill/config",
		},
	}
}
