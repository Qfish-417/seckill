// D:/桌面/goproject/grpc/seckill/coustom/handler.go
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type OrderMessage struct {
	UserId    int64  `json:"user_id"`
	RequestId string `json:"request_id"`
	EventId   int64  `json:"event_id"`
	ItemId    int64  `json:"item_id"`
	Quantity  int    `json:"quantity"`
	Timestamp int64  `json:"timestamp"`
	Signature string `json:"signature"`
}

type ConsumerHandler struct {
	db        *sql.DB
	wg        sync.WaitGroup
	semaphore chan struct{}
}

func NewConsumerHandler(db *sql.DB, maxWorkers int) *ConsumerHandler {
	return &ConsumerHandler{
		db:        db,
		semaphore: make(chan struct{}, maxWorkers),
	}
}

func (h *ConsumerHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *ConsumerHandler) Cleanup(sarama.ConsumerGroupSession) error { h.wg.Wait(); return nil }

func (h *ConsumerHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		h.wg.Add(1)
		h.semaphore <- struct{}{}
		go func(msg *sarama.ConsumerMessage) {
			defer h.wg.Done()
			defer func() { <-h.semaphore }()
			h.processMessage(sess, msg)
		}(msg)
	}
	return nil
}

func (h *ConsumerHandler) processMessage(sess sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	var orderMsg OrderMessage
	if err := json.Unmarshal(msg.Value, &orderMsg); err != nil {
		log.Printf("❌ Unmarshal error: %v", err)
		sess.MarkMessage(msg, "")
		return
	}

	for i := 0; i < 3; i++ {
		if err := h.createOrder(&orderMsg); err == nil {
			sess.MarkMessage(msg, "")
			log.Printf("✅ Order created: %s", orderMsg.RequestId)
			return
		}
		time.Sleep(time.Second * time.Duration(i+1))
	}
	log.Printf("❌ Failed to create order: %s", orderMsg.RequestId)
}

func (h *ConsumerHandler) createOrder(msg *OrderMessage) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	var exists int
	err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM orders WHERE order_id = ?", msg.RequestId).Scan(&exists)
	if err != nil {
		return fmt.Errorf("check exists: %w", err)
	}
	if exists > 0 {
		tx.Commit()
		return nil
	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO orders (order_id, user_id, item_id, quantity, status, created_at, updated_at) 
         VALUES (?, ?, ?, ?, 0, NOW(), NOW())`,
		msg.RequestId, msg.UserId, msg.ItemId, msg.Quantity)
	if err != nil {
		return fmt.Errorf("insert order: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`UPDATE seckill_events SET remaining_stock = remaining_stock - ? WHERE event_id = ?`,
		msg.Quantity, msg.EventId)
	if err != nil {
		return fmt.Errorf("update stock: %w", err)
	}

	return tx.Commit()
}
