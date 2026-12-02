package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"time"

	"media-pipeline/model"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	filename := flag.String("file", "input.mp4", "назва вхідного файлу")
	resolution := flag.String("res", "1280x720", "цільова роздільна здатність")
	count := flag.Int("n", 1, "кількість завдань для публікації")
	flag.Parse()

	conn, err := amqp.Dial(model.AMQPURL)
	if err != nil {
		log.Fatalf("[PRODUCER] Не вдалося підключитися до RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("[PRODUCER] Не вдалося відкрити канал: %v", err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclare(model.QueueName, true, false, false, false, nil)
	if err != nil {
		log.Fatalf("[PRODUCER] Не вдалося оголосити чергу: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for i := 0; i < *count; i++ {
		task := model.VideoTask{
			ID:         uuid.NewString(),
			Filename:   *filename,
			Resolution: *resolution,
			CreatedAt:  time.Now().UTC(),
		}
		body, err := json.Marshal(task)
		if err != nil {
			log.Fatalf("[PRODUCER] Помилка серіалізації: %v", err)
		}

		err = ch.PublishWithContext(ctx, "", q.Name, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		})
		if err != nil {
			log.Fatalf("[PRODUCER] Помилка публікації: %v", err)
		}
		log.Printf("[PRODUCER] Опубліковано завдання %s (%s, %s) у чергу %q",
			task.ID, task.Filename, task.Resolution, q.Name)
	}
}
