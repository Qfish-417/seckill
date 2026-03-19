// D:/桌面/goproject/grpc/seckill/coustom/config.go
package main

type KafkaConfig struct {
	Brokers []string `json:"brokers"`
	Version string   `json:"version"`
}

type ConsumerConfig struct {
	GroupId  string `json:"group_id"`
	Topic    string `json:"topic"`
	Workers  int    `json:"workers"`
	MaxRetry int    `json:"max_retry"`
}

type DBConfig struct {
	User     string `json:"user"`
	Password string `json:"password"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Database string `json:"database"`
	Charset  string `json:"charset"`
}
