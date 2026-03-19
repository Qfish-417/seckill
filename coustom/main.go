// D:/桌面/goproject/grpc/seckill/coustom/main.go
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	_ "github.com/go-sql-driver/mysql"
	clientv3 "go.etcd.io/etcd/client/v3"
)

var (
	etcdCli            *clientv3.Client
	currentKafkaCfg    *KafkaConfig
	currentConsumerCfg *ConsumerConfig
	currentDBCfg       *DBConfig

	consumerCtx    context.Context
	consumerCancel context.CancelFunc
	consumerWG     sync.WaitGroup

	reloadMu sync.Mutex
)

func loadConfig() error {
	// ⭐ 关键检查
	if etcdCli == nil {
		log.Println("❌ [loadConfig] FATAL: etcdCli is nil!")
		return fmt.Errorf("etcdCli is nil")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	log.Println("🔍 [loadConfig] Getting kafka config...")
	respK, err := etcdCli.Get(ctx, "seckill/config/kafka")
	if err != nil {
		return fmt.Errorf("get kafka config: %w", err)
	}
	if len(respK.Kvs) == 0 {
		return fmt.Errorf("kafka config not found")
	}
	kCfg := &KafkaConfig{}
	if err := json.Unmarshal(respK.Kvs[0].Value, kCfg); err != nil {
		return fmt.Errorf("parse kafka config: %w", err)
	}

	log.Println("🔍 [loadConfig] Getting consumer config...")
	respC, err := etcdCli.Get(ctx, "seckill/config/consumer")
	if err != nil {
		return fmt.Errorf("get consumer config: %w", err)
	}
	if len(respC.Kvs) == 0 {
		return fmt.Errorf("consumer config not found")
	}
	cCfg := &ConsumerConfig{}
	if err := json.Unmarshal(respC.Kvs[0].Value, cCfg); err != nil {
		return fmt.Errorf("parse consumer config: %w", err)
	}

	log.Println("🔍 [loadConfig] Getting database config...")
	respD, err := etcdCli.Get(ctx, "seckill/config/database")
	if err != nil {
		return fmt.Errorf("get database config: %w", err)
	}
	if len(respD.Kvs) == 0 {
		return fmt.Errorf("database config not found")
	}
	dCfg := &DBConfig{}
	if err := json.Unmarshal(respD.Kvs[0].Value, dCfg); err != nil {
		return fmt.Errorf("parse database config: %w", err)
	}

	currentKafkaCfg = kCfg
	currentConsumerCfg = cCfg
	currentDBCfg = dCfg

	log.Printf("📝 Config Loaded: Brokers=%v, Topic=%s, Group=%s, DB=%s:%d/%s",
		currentKafkaCfg.Brokers, currentConsumerCfg.Topic, currentConsumerCfg.GroupId,
		currentDBCfg.Host, currentDBCfg.Port, currentDBCfg.Database)
	return nil
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("=========================================")
	log.Println("🚀 Consumer Service Starting...")
	log.Println("=========================================")

	// ⭐ 1. 初始化 Etcd
	log.Println("🔗 [main] Creating etcd client...")
	var err error
	etcdCli, err = clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:2379"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("❌ [main] Failed to create etcd client: %v", err)
	}

	// ⭐ 双重检查
	if etcdCli == nil {
		log.Fatalf("❌ [main] etcdCli is nil after creation!")
	}
	log.Println("✅ [main] Etcd client created")

	// ⭐ 测试连接
	log.Println("🔗 [main] Testing etcd connection...")
	testCtx, testCancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, testErr := etcdCli.Get(testCtx, "test")
	testCancel()
	if testErr != nil {
		log.Fatalf("❌ [main] Etcd connection test failed: %v", testErr)
	}
	log.Println("✅ [main] Etcd connection test passed")

	defer etcdCli.Close()

	// ⭐ 2. 加载配置
	log.Println("📖 [main] Loading config...")
	if err := loadConfig(); err != nil {
		log.Fatalf("❌ [main] Failed to load config: %v", err)
	}

	// ⭐ 3. 初始化数据库
	log.Println("🗄️ [main] Initializing database...")
	db, err := initDatabase()
	if err != nil {
		log.Fatalf("❌ [main] Failed to init database: %v", err)
	}
	defer db.Close()

	// ⭐ 4. 启动消费者
	log.Println("📥 [main] Starting consumer group...")
	startConsumerGroup(db)

	// ⭐ 5. 监听配置变化
	watchChan := etcdCli.Watch(context.Background(), "seckill/config", clientv3.WithPrefix())
	go watchConfigChanges(db, watchChan)

	// ⭐ 6. 等待信号
	log.Println("⏳ [main] Waiting for shutdown signal...")
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	log.Println("🛑 Shutting down...")
	if consumerCancel != nil {
		consumerCancel()
	}
	consumerWG.Wait()
	log.Println("👋 Stopped.")
}

func startConsumerGroup(db *sql.DB) {
	reloadMu.Lock()
	defer reloadMu.Unlock()

	if consumerCancel != nil {
		consumerCancel()
		consumerWG.Wait()
	}

	cfg := sarama.NewConfig()
	version, err := sarama.ParseKafkaVersion(currentKafkaCfg.Version)
	if err != nil {
		version = sarama.V2_8_0_0
	}
	cfg.Version = version
	cfg.Consumer.Return.Errors = true
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest

	client, err := sarama.NewClient(currentKafkaCfg.Brokers, cfg)
	if err != nil {
		log.Fatalf("❌ Failed to create Kafka client: %v", err)
	}

	group, err := sarama.NewConsumerGroupFromClient(currentConsumerCfg.GroupId, client)
	if err != nil {
		log.Fatalf("❌ Failed to create consumer group: %v", err)
	}

	consumerCtx, consumerCancel = context.WithCancel(context.Background())
	consumerWG.Add(1)

	go func() {
		defer consumerWG.Done()
		handler := NewConsumerHandler(db, currentConsumerCfg.Workers)
		for {
			if err := group.Consume(consumerCtx, []string{currentConsumerCfg.Topic}, handler); err != nil {
				if err == context.Canceled {
					return
				}
				log.Printf("❌ Consume error: %v", err)
				time.Sleep(2 * time.Second)
			}
			if consumerCtx.Err() != nil {
				return
			}
		}
	}()
	log.Println("✅ Consumer group started")
}

func initDatabase() (*sql.DB, error) {
	if currentDBCfg == nil {
		return nil, fmt.Errorf("database config is nil")
	}

	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=%s&parseTime=True&loc=Local",
		currentDBCfg.User,
		currentDBCfg.Password,
		currentDBCfg.Host,
		currentDBCfg.Port,
		currentDBCfg.Database,
		currentDBCfg.Charset,
	)

	log.Printf("🔗 Connecting to MySQL: %s:%d/%s", currentDBCfg.Host, currentDBCfg.Port, currentDBCfg.Database)

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(50)
	db.SetMaxIdleConns(20)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := db.Ping(); err != nil {
		return nil, err
	}

	log.Println("✅ Database connected")
	return db, nil
}

func watchConfigChanges(db *sql.DB, watchChan clientv3.WatchChan) {
	for range watchChan {
		log.Println("🔄 Config change detected...")
		if err := loadConfig(); err != nil {
			log.Printf("❌ Reload config failed: %v", err)
			continue
		}
		startConsumerGroup(db)
	}
}
