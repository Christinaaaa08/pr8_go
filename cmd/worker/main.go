package main

import (
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"media-pipeline/model"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	conn, err := amqp.Dial(model.AMQPURL)
	if err != nil {
		log.Fatalf("[WORKER] Не вдалося підключитися до RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("[WORKER] Не вдалося відкрити канал: %v", err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclare(model.QueueName, true, false, false, false, nil)
	if err != nil {
		log.Fatalf("[WORKER] Не вдалося оголосити чергу: %v", err)
	}

	// autoAck = false — підтверджуємо вручну після обробки.
	msgs, err := ch.Consume(q.Name, "", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("[WORKER] Не вдалося підписатися на чергу: %v", err)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	log.Printf("[WORKER] Очікування завдань у черзі %q. Ctrl+C для виходу.", q.Name)
	for {
		select {
		case <-stop:
			log.Println("[WORKER] Зупинка воркера.")
			return
		case msg, ok := <-msgs:
			if !ok {
				log.Println("[WORKER] Канал доставки закрито брокером.")
				return
			}
			handle(msg)
		}
	}
}

func handle(msg amqp.Delivery) {
	var task model.VideoTask
	if err := json.Unmarshal(msg.Body, &task); err != nil {
		log.Printf("[WORKER] Некоректне повідомлення (%v), відхилено без повтору", err)
		_ = msg.Nack(false, false)
		return
	}

	log.Printf("[WORKER] ▶ Початок обробки %s: %s -> %s", task.ID, task.Filename, task.Resolution)
	time.Sleep(2 * time.Second) 
	log.Printf("[WORKER] ✔ Завершено обробку %s", task.ID)

	if err := msg.Ack(false); err != nil {
		log.Printf("[WORKER] Помилка ACK: %v", err)
	}
}
