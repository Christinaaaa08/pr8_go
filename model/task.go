package model

import "time"

const (
	QueueName = "video_tasks"
	AMQPURL   = "amqp://guest:guest@localhost:5672/"
)

type VideoTask struct {
	ID         string    `json:"id"`
	Filename   string    `json:"filename"`
	Resolution string    `json:"resolution"`
	CreatedAt  time.Time `json:"created_at"`
}
