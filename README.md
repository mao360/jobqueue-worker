# jobqueue-worker

Подключается к scheduler, берёт задачи, исполняет, репортит прогресс и результат.

## Как работает

- bidi-стрим `Connect` к scheduler: hello → writer-горутина → receive-loop
- accept/cancel/heartbeat, таймаут задачи через `context.WithTimeout`
- классификация результата: succeeded / failed / timeout / cancelled
- reconnect с backoff, graceful shutdown через `ctx` + `jobs.Wait()`

## Слои

- `domain` - модель задачи, результат
- `handler` - хендлеры задач (pluggable через интерфейс)
- `worker` - сессия, стрим, жизненный цикл
- `app` - wiring, shutdown

## Хендлеры

- `echo` - возвращает payload
- `sleep` - спит N секунд
- `hash` - хеш payload

## Запуск

- Локально: `make run`
- Docker: `docker compose up` (образ `ghcr.io/mao360/jobqueue-worker`)
- Тесты: `make test`