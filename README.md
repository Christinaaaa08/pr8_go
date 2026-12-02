# Практична робота №8 — черга завдань RabbitMQ на Go

## Мета
Зробити дві програми: одна ставить завдання в чергу, друга забирає їх із черги й обробляє. Зв’язок між ними йде через RabbitMQ.

## Що це за програма
У проєкті є дві окремі програми:

- **Producer** (`cmd/producer`) — створює завдання на обробку відео й кладе його в чергу `video_tasks`.
- **Worker** (`cmd/worker`) — читає завдання з черги, «обробляє» його (для прикладу — пауза 2 секунди) і підтверджує, що роботу виконано.

Самі програми один з одним не з’єднуються. Вони спілкуються тільки через **RabbitMQ**. Це як поштова скринька: producer кидає листа, worker його забирає.

## Що потрібно встановити

1. **Go** — з офіційного сайту <https://go.dev/dl/> (Windows installer `.msi`).
2. **Docker Desktop** — з <https://www.docker.com/products/docker-desktop/>.

RabbitMQ окремо встановлювати не треба: він запускається в Docker.

Перевірити:

```powershell
go version
docker --version
```

## Як запустити

Потрібно **два термінали**. Обидва відкрити в папці `pr8_go`.

### 1. Підняти RabbitMQ

```powershell
docker compose up -d
```

Запуститься контейнер `rabbitmq-service`. Перевірити:

```powershell
docker ps
```

### 2. Термінал 1 — worker

```powershell
go run ./cmd/worker
```

Worker підключиться до RabbitMQ і почне чекати завдання:

```text
[WORKER] Очікування завдань у черзі "video_tasks". Ctrl+C для виходу.
```

### 3. Термінал 2 — producer

```powershell
go run ./cmd/producer -file "movie.mp4" -res "1920x1080" -n 2
```

Ця команда створить **два** завдання. Можна змінювати параметри:

| Параметр | Що означає | За замовчуванням |
|---|---|---|
| `-file` | Назва вхідного файлу | `input.mp4` |
| `-res` | Цільова роздільна здатність | `1280x720` |
| `-n` | Скільки завдань створити | `1` |

### 4. Зупинити

- Worker — `Ctrl + C`.
- RabbitMQ — `docker compose down`.

Якщо треба видалити й дані черги:

```powershell
docker compose down -v
```

## Скріншот 1 — запуск RabbitMQ

![Запуск RabbitMQ](screenshots/rabbitmq.png)

Після запуску RabbitMQ також доступна веб-панель:

```text
http://localhost:15672
```

Логін і пароль — `guest` / `guest`.

## Скріншот 2 — producer і worker у роботі

![Черга в роботі](screenshots/pipeline.png)

На скріншоті видно повний цикл:

1. Worker запустився й чекає завдання.
2. Producer відправив два завдання в чергу.
3. Worker по черзі обробив обидва.

## Скріншот 3 — стан черги

![Стан черги](screenshots/queue.png)

Перевірити чергу можна командою:

```powershell
docker exec rabbitmq-service rabbitmqctl list_queues name messages_ready messages_unacknowledged
```

- `messages_ready` — скільки повідомлень лежить у черзі й чекає обробки.
- `messages_unacknowledged` — скільки вже взято в роботу, але ще не підтверджено.

## Розбір коду простими словами

### 1. `model/task.go` — спільні налаштування й модель

```go
const (
    QueueName = "video_tasks"
    AMQPURL   = "amqp://guest:guest@localhost:5672/"
)
```

- `QueueName` — назва черги. Producer і worker використовують однакову назву, тому й знаходять одне одного.
- `AMQPURL` — адреса RabbitMQ з логіном і паролем.

```go
type VideoTask struct {
    ID         string    `json:"id"`
    Filename   string    `json:"filename"`
    Resolution string    `json:"resolution"`
    CreatedAt  time.Time `json:"created_at"`
}
```

Це одне завдання. Воно перетворюється в JSON і саме в такому вигляді подорожує через чергу.

### 2. Producer — відправка завдання

Спочатку читаються параметри командного рядка:

```go
filename := flag.String("file", "input.mp4", "назва вхідного файлу")
resolution := flag.String("res", "1280x720", "цільова роздільна здатність")
count := flag.Int("n", 1, "кількість завдань для публікації")
```

Потім програма підключається до RabbitMQ:

```go
conn, err := amqp.Dial(model.AMQPURL)
```

Відкриває канал і оголошує чергу:

```go
ch, err := conn.Channel()
q, err := ch.QueueDeclare(model.QueueName, true, false, false, false, nil)
```

`true` біля назви означає, що черга «довговічна» (durable) — вона не зникне після перезапуску RabbitMQ.

Далі в циклі створюється завдання:

```go
task := model.VideoTask{
    ID:         uuid.NewString(),
    Filename:   *filename,
    Resolution: *resolution,
    CreatedAt:  time.Now().UTC(),
}
```

`uuid.NewString()` дає унікальний `id`.

Завдання перетворюється в JSON і відправляється:

```go
body, _ := json.Marshal(task)
err = ch.PublishWithContext(ctx, "", q.Name, false, false, amqp.Publishing{
    ContentType:  "application/json",
    DeliveryMode: amqp.Persistent,
    Body:         body,
})
```

`DeliveryMode: amqp.Persistent` просить RabbitMQ зберегти повідомлення на диску, щоб воно не загубилося.

### 3. Worker — отримання й обробка

Worker теж підключається до RabbitMQ і оголошує ту саму чергу.

Підписка на чергу:

```go
msgs, err := ch.Consume(q.Name, "", false, false, false, false, nil)
```

Другий параметр `false` (autoAck) означає: **не підтверджувати автоматично**. Worker сам скаже RabbitMQ, коли роботу дійсно виконано.

Обробка одного повідомлення:

```go
func handle(msg amqp.Delivery) {
    var task model.VideoTask
    if err := json.Unmarshal(msg.Body, &task); err != nil {
        log.Printf("[WORKER] Некоректне повідомлення (%v), відхилено без повтору", err)
        _ = msg.Nack(false, false)
        return
    }
    ...
}
```

Якщо JSON зламаний, повідомлення відхиляється через `Nack` і не повертається в чергу.

Імітація роботи:

```go
time.Sleep(2 * time.Second)
```

У реальній програмі тут була б конвертація відео.

Підтвердження:

```go
if err := msg.Ack(false); err != nil { ... }
```

`Ack` каже RabbitMQ: «це повідомлення оброблено, можеш його видалити».

### 4. Коректна зупинка worker

```go
stop := make(chan os.Signal, 1)
signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
```

`Ctrl + C` надсилає сигнал. Worker ловить його й завершується акуратно, а не обривається посеред роботи.

## Що таке черга простими словами
Черга — це список завдань, які треба виконати.

Producer додає завдання в кінець. Worker бере завдання з початку й обробляє. Якщо workerів кілька, вони розберуть чергу швидше.

Головна перевага: producer не чекає, поки завдання виконають. Він просто поклав його в чергу й пішов далі.

## Можливі помилки

| Помилка | Що означає |
|---|---|
| `connection refused` | RabbitMQ не запущений або порт `5672` зайнятий |
| `ACCESS_REFUSED` | Неправильний логін або пароль |
| `no such host` | Неправильна адреса в `AMQPURL` |
| Повідомлення не зникає з черги | Worker не викликав `Ack` |

## Висновок
Практична показує, як на Go організувати роботу через чергу повідомлень. Producer і worker не знають один про одного, але разом виконують роботу через RabbitMQ. Такий підхід зручний, коли завдань багато і їх треба обробляти у фоні.
