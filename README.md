## Leon Time Task

Web-приложение на Java (Spring Boot), которое каждую секунду записывает текущее время в базу данных и предоставляет REST endpoint для получения всех записей.

### Обработка недоступности БД

Circuit Breaker (Resilience4j) + буферизация + автоматическое восстановление

1. **Circuit Breaker** отслеживает состояние БД:
   - При >= 50% неудачных запросов из последних 10 операций -> состояние `OPEN`
   - Через 5 секунд -> переход в `HALF_OPEN` для тестирования доступности БД
   - При успешных тестовых запросах -> возврат в `CLOSED`

2. **Fallback метод** (`dbFallback()`) при ошибке записи:
   - Переводит сервис в режим `BUFFERING`
   - Добавляет тик в `recoveryBuffer`
   - Запускает процесс восстановления

3. **Автоматическое восстановление** (`checkAndRecover()`, каждые 5 секунд):
   - Проверяет наличие данных в буфере или состояние Circuit Breaker
   - При восстановлении БД сливает буфер в БД с сохранением хронологического порядка

### Обработка медленных запросов

Адаптивная буферизация на основе времени выполнения запросов

- Порог медленного запроса: 500 мс (`app.writer.slow-insert-threshold-ms`)
- Порог адаптивной буферизации: 2000 мс (`app.writer.adaptive-buffer-threshold-ms`)

### Сохранение данных при остановке приложения

`@PreDestroy` метод `shutdown()` сериализует все незаписанные данные в JSON файл

- При остановке приложения все тики из `recoveryBuffer` и `writeQueue` сохраняются в файл
- Путь к файлу: `/data/pending/times-buffer-pending.json` (настраивается через `app.writer.pending-file-path`)
- При следующем запуске файл можно обработать для восстановления данных (функционал не реализовывал)

### Хронологический порядок записей

MongoDB Capped Collection + синхронная запись + отсутствие индексов

MongoDB - это единственная из рассматриваемых БД (MySQL, PostgreSQL, MongoDB), которая позволяет читать данные в том порядке, в котором они были вставлены, при условии:
- Использования capped collection
- Синхронной записи
- Отсутствия индексов на поле timestamp

PostgreSQL и MySQL позволяют сохранить порядок только при дополнительных сортировках или индексах. 


### Мониторинг и метрики

### Prometheus метрики

Приложение экспортирует метрики через `/actuator/prometheus`:

- `times.database.writes` - количество успешных записей в БД
- `times.database.failures` - количество ошибок подключения к БД
- `times.database.write.duration` - время выполнения записи в БД
- `times.write_queue.size` - размер очереди записи
- `times.recovery_buffer.size` - размер буфера восстановления

### Grafana Dashboard

Преднастроенный дашборд находится в `grafana/dashboards/leon-time-task-dashboard.json` и отображает:
- Размеры очередей и буферов
- Количество записей и ошибок
- Время выполнения запросов к БД


### Запуск всех сервисов (Docker Compose)

```bash
docker-compose up -d
```

Сервисы:
- **Приложение**: http://localhost:8089
- **Prometheus**: http://localhost:9091
- **Grafana**: http://localhost:3000 (admin/admin)
- **MongoDB**: localhost:27018

### Остановка всех сервисов

```bash
docker-compose down
```

### Проверка работы без БД

1. **Запустить приложение:**
   ```bash
   docker-compose up -d
   ```
2. **Открыть UI метрик Grafana**
   ```bash
   http://localhost:3000
   ```

   Желательно подождать 20-30 секунд пока подгрузится ui.

   Логин:  admin

   Пароль: admin 


2. **Остановить MongoDB:**
   ```bash
   docker stop leon-time-task-mongodb
   ```

При этом можно наблюдать как растет буфер и падает запись в БД

4. **Проверить endpoint (должен вернуть 503):**
   ```bash
   curl http://localhost:8089/times
   ```

   Ответ:
   ```json
   {
     "status": "error",
     "code": "SERVICE_TEMPORARILY_UNAVAILABLE",
     "message": "База данных временно недоступна. Попробуйте позже.",
     "details": "Сервис работает в режиме буферизации."
   }
   ```

5. **Запустить MongoDB обратно:**
   ```bash
   docker start leon-time-task-mongodb
   ```
   
Увидим, что буфер опустошился, все сообщения были записаны в БД.


6. **Проверить endpoint (должен вернуть 200):**
   ```bash
   curl http://localhost:8089/times
   ```

   Ответ:
   ```json
   [
    {
        "id": "6979fa45a54c442372c8bb88",
        "timestamp": "2026-01-28T12:00:05.678Z"
    },
    {
        "id": "6979fa46a54c442372c8bb89",
        "timestamp": "2026-01-28T12:00:06.659Z"
    },
    {
        "id": "6979fa47a54c442372c8bb8a",
        "timestamp": "2026-01-28T12:00:07.659Z"
    }
   ]
   ```

**Логи приложения:**
   ```bash
   docker logs -f leon-time-task-app
   ```
