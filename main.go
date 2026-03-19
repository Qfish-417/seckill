package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"seckill/config"
	pb "seckill/seckill/gen/seckillv1"
	"strings"
	"time"

	"github.com/IBM/sarama"
	_ "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type server struct {
	pb.UnimplementedSeckillServiceServer
	redisClient   *redis.Client
	kafkaProducer sarama.AsyncProducer
	kafkaClient   sarama.Client
	db            *sql.DB
}

func (s *server) Seckill(ctx context.Context, req *pb.SeckillRequest) (*pb.SeckillReply, error) {
	userKey := fmt.Sprintf("seckill:user:%d:%d", req.EventId, req.UserId)
	itemKey := fmt.Sprintf("seckill:product:%d", req.ItemId)

	luaScript := `
    local userKey = KEYS[1]
    local itemKey = KEYS[2]
    if redis.call("EXISTS", userKey) == 1 then
        return -1
    end
    local stock = redis.call("DECR", itemKey)
    if stock < 0 then
        redis.call("INCR", itemKey)
        return 0
    end
    redis.call("SET", userKey, "1", "EX", 86400)
    return 1`

	result, err := s.redisClient.Eval(ctx, luaScript, []string{userKey, itemKey}).Int()
	if err != nil {
		log.Printf("redis error: %v", err)
		return &pb.SeckillReply{
			Success: false,
			Message: "System busy, please try again later",
		}, nil
	}

	switch result {
	case 1:
		orderMsg := &pb.SeckillRequest{
			UserId:    req.UserId,
			RequestId: req.RequestId,
			EventId:   req.EventId,
			ItemId:    req.ItemId,
			Quantity:  req.Quantity,
			Timestamp: req.Timestamp,
			Signature: req.Signature,
		}
		data, err := json.Marshal(orderMsg)
		if err != nil {
			log.Printf("marshal order message error: %v", err)
			rollbackScript := `redis.call('INCR', KEYS[1])`
			s.redisClient.Eval(ctx, rollbackScript, []string{itemKey})
		}

		// ⭐ 使用 config.GetConfig() 获取 topic
		topicName := config.GetConfig().Kafka.Producer.Topic
		msg := sarama.ProducerMessage{
			Topic: topicName,
			Key:   sarama.StringEncoder(fmt.Sprintf("%d", req.UserId)),
			Value: sarama.ByteEncoder(data),
		}
		s.kafkaProducer.Input() <- &msg

		return &pb.SeckillReply{
			Success: true,
			Message: "Seckill successful!",
		}, nil
	case 0:
		return &pb.SeckillReply{
			Success: false,
			Message: "Out of stock",
		}, nil
	case -1:
		return &pb.SeckillReply{
			Success: false,
			Message: "You have already purchased this item",
		}, nil
	default:
		return &pb.SeckillReply{
			Success: false,
			Message: "Unknown error",
		}, nil
	}
}

func main() {
	etcdEndpoints := flag.String("etcd", "127.0.0.1:2379", "etcd endpoints")
	etcdRootPath := flag.String("root", "seckill/config", "etcd root path")
	initConfig := flag.Bool("init", false, "initialize etcd with default config")
	flag.Parse()

	ctx := context.Background()

	// 如果指定 -init，写入默认配置到 etcd
	if *initConfig {
		if err := initEtcdConfig(ctx, *etcdEndpoints, *etcdRootPath); err != nil {
			log.Fatalf("初始化 etcd 配置失败: %v", err)
		}
		log.Println("✅ etcd 配置初始化完成")
		return
	}

	// 从 etcd 加载配置
	endpoints := strings.Split(*etcdEndpoints, ",")
	_, err := config.LoadFromEtcd(ctx, endpoints, *etcdRootPath)
	if err != nil {
		log.Fatalf("❌ 从 etcd 加载配置失败: %v\n提示：使用 -init 参数初始化配置", err)
	}

	// ⭐ 获取配置
	cfg := config.GetConfig()

	// 初始化 Redis
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.Redis.Addr,
		Password:     cfg.Redis.Password,
		DB:           cfg.Redis.DB,
		PoolSize:     cfg.Redis.PoolSize,
		MinIdleConns: cfg.Redis.MinIdleConns,
		MaxRetries:   cfg.Redis.MaxRetries,
		DialTimeout:  cfg.Redis.DialTimeout,
		ReadTimeout:  cfg.Redis.ReadTimeout,
		WriteTimeout: cfg.Redis.WriteTimeout,
	})

	// 初始化 Kafka
	kafkaVersion, err := sarama.ParseKafkaVersion(cfg.Kafka.Version)
	if err != nil {
		log.Panicln(err)
	}

	kafkaCfg := sarama.NewConfig()
	kafkaCfg.Version = kafkaVersion
	kafkaCfg.Producer.RequiredAcks = sarama.RequiredAcks(cfg.Kafka.Producer.RequiredAcks)
	kafkaCfg.Producer.Retry.Max = cfg.Kafka.Producer.MaxRetries
	kafkaCfg.Producer.Timeout = cfg.Kafka.Producer.Timeout
	kafkaCfg.Producer.Flush.Messages = cfg.Kafka.Producer.BatchSize
	kafkaCfg.Producer.Flush.Frequency = cfg.Kafka.Producer.FlushFrequency
	kafkaCfg.Producer.Return.Successes = true
	kafkaCfg.Producer.Return.Errors = true
	kafkaCfg.ChannelBufferSize = cfg.Kafka.Producer.ChannelBufferSize

	kafkaClient, err := sarama.NewClient(cfg.Kafka.Brokers, kafkaCfg)
	if err != nil {
		log.Panicln(err)
	}

	kafkaAsyncProducer, err := sarama.NewAsyncProducerFromClient(kafkaClient)
	if err != nil {
		log.Panicln(err)
	}

	// 初始化 MySQL
	mysqlDsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=%s&parseTime=%t&loc=%s",
		cfg.MySQL.User,
		cfg.MySQL.Password,
		cfg.MySQL.Host,
		cfg.MySQL.Port,
		cfg.MySQL.Database,
		cfg.MySQL.Charset,
		cfg.MySQL.ParseTime,
		cfg.MySQL.Loc,
	)
	db, err := sql.Open("mysql", mysqlDsn)
	if err != nil {
		log.Panicln(err)
	}
	db.SetMaxOpenConns(cfg.MySQL.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MySQL.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.MySQL.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.MySQL.ConnMaxIdleTime)
	if err = db.Ping(); err != nil {
		log.Panicln(err)
	}

	// 启动 gRPC 服务
	listen, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Server.Port))
	if err != nil {
		log.Panicln(err)
	}

	svc := &server{
		redisClient:   rdb,
		kafkaProducer: kafkaAsyncProducer,
		kafkaClient:   kafkaClient,
		db:            db,
	}

	grpcServer := grpc.NewServer()
	pb.RegisterSeckillServiceServer(grpcServer, svc)
	reflection.Register(grpcServer)
	fmt.Println("===========================================")
	fmt.Println("  🚀 gRPC Server Starting...")
	fmt.Printf("  Listen: 0.0.0.0:%d\n", cfg.Server.Port)
	fmt.Printf("  Redis: %s\n", cfg.Redis.Addr)
	fmt.Printf("  Kafka Topic: %s\n", cfg.Kafka.Producer.Topic)
	fmt.Printf("  Kafka Brokers: %v\n", cfg.Kafka.Brokers)
	fmt.Printf("  MySQL: %s:%d/%s\n", cfg.MySQL.Host, cfg.MySQL.Port, cfg.MySQL.Database)
	fmt.Println("===========================================")

	if err := grpcServer.Serve(listen); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

// initEtcdConfig 初始化 etcd 配置
func initEtcdConfig(ctx context.Context, endpoints string, rootPath string) error {
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(endpoints, ","),
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	cfg := config.GetDefaultConfig()
	cfg.Etcd.Endpoints = strings.Split(endpoints, ",")
	cfg.Etcd.RootPath = rootPath

	// 写入各配置项
	configs := map[string]interface{}{
		rootPath + "/server":         cfg.Server,
		rootPath + "/redis":          cfg.Redis,
		rootPath + "/kafka":          cfg.Kafka,
		rootPath + "/kafka/producer": cfg.Kafka.Producer,
		rootPath + "/kafka/consumer": cfg.Kafka.Consumer,
		rootPath + "/mysql":          cfg.MySQL,
	}

	for key, value := range configs {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		_, err = client.Put(ctx, key, string(data))
		if err != nil {
			return err
		}
		log.Printf("写入配置: %s", key)
	}

	return nil
}
