package ru.neustupov.leontimetask.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import ru.neustupov.leontimetask.model.TimeRecord;
import ru.neustupov.leontimetask.repository.TimeRepository;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.resilience4j.circuitbreaker.CircuitBreaker.State.CLOSED;

@Service
@EnableScheduling
public class TimeService {

    private static final Logger log = LoggerFactory.getLogger(TimeService.class);

    private final TimeRepository repository;
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final Counter databaseFailureCounter;
    private final Counter databaseWriteCounter;
    private final Timer databaseWriteTimer;
    private final int queueCapacity;
    private final long slowInsertThreshold;
    private final long adaptiveBufferThreshold;
    private final String pendingFilePath;
    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    private final BlockingQueue<Instant> writeQueue;                                               // Основная очередь
    private final ConcurrentLinkedDeque<Instant> recoveryBuffer = new ConcurrentLinkedDeque<>();   // Буфер восстановления
    private volatile RecoveryPhase recoveryPhase = RecoveryPhase.NORMAL;
    private final AtomicBoolean isRecovering = new AtomicBoolean(false);
    private ExecutorService writerExecutor;
    private ExecutorService recoveryExecutor;
    private volatile boolean shutdown;

    public TimeService(
            TimeRepository repository,
            CircuitBreakerRegistry circuitBreakerRegistry,
            MeterRegistry meterRegistry,
            @Value("${app.writer.queue-capacity:500000}") int queueCapacity,
            @Value("${app.writer.slow-insert-threshold-ms:500}") long slowInsertThreshold,
            @Value("${app.writer.adaptive-buffer-threshold-ms:2000}") long adaptiveBufferThreshold,
            @Value("${app.writer.pending-file-path:/data/pending/times-buffer-pending.json}") String pendingFilePath
    ) {
        this.repository = repository;
        this.circuitBreakerRegistry = circuitBreakerRegistry;
        this.databaseFailureCounter = Counter.builder("times.database.failures")
                .description("Количество ошибок подключения к базе данных")
                .register(meterRegistry);
        this.databaseWriteCounter = Counter.builder("times.database.writes")
                .description("Количество успешных записей в базу данных")
                .register(meterRegistry);
        this.databaseWriteTimer = Timer.builder("times.database.write.duration")
                .description("Время выполнения записи в базу данных")
                .register(meterRegistry);
        this.queueCapacity = queueCapacity;
        this.slowInsertThreshold = slowInsertThreshold;
        this.adaptiveBufferThreshold = adaptiveBufferThreshold;
        this.pendingFilePath = pendingFilePath;
        this.writeQueue = new ArrayBlockingQueue<>(queueCapacity);
    }

    @PostConstruct
    public void startWriter() {
        writerExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "time-writer");
            t.setDaemon(false);
            return t;
        });
        recoveryExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "time-recovery");
            t.setDaemon(false);
            return t;
        });
        writerExecutor.submit(this::writerLoop);
        log.info("Поток записи запущен, размер очереди={}", queueCapacity);
    }

    /**
     * Раз в секунду создаёт метку времени и кладёт в очередь на запись.
     */
    @Scheduled(fixedRate = 1000)
    public void generateTime() {
        if (shutdown) return;
        Instant now = Instant.now();
        boolean offered = writeQueue.offer(now);
        if (offered) {
            log.debug("Тик {} добавлен в очередь на запись (размер очереди={}).", now, writeQueue.size());
            return;
        }

        // Сюда скорее всего не дойдем, но на всякий случай выведем в лог
        log.error("Очередь записи переполнена: тик {} отброшен (ёмкость очереди={}, размер буфера={}).",
                now, queueCapacity, recoveryBuffer.size());
    }

    /**
     * Каждые 5 секунд проверяет необходимость восстановления и запускает его при условиях.
     * - есть данные в recoveryBuffer
     * - ИЛИ circuit breaker не CLOSED (БД недоступна)
     * - ИЛИ есть элементы в очереди И мы уже в режиме восстановления (recoveryPhase != NORMAL)
     * - ИЛИ есть элементы в очереди И circuit breaker не CLOSED (БД недоступна, но тики еще в очереди)
     */
    @Scheduled(fixedRate = 5000)
    public void checkAndRecover() {
        if (shutdown) return;
        if (!isRecovering.compareAndSet(false, true)) return;

        boolean recoveryBufferIsNotEmpty = !recoveryBuffer.isEmpty();
        var cb = circuitBreakerRegistry.circuitBreaker("dbWriter");
        boolean shouldRecover = isShouldRecover(cb, recoveryBufferIsNotEmpty);

        if (!shouldRecover) {
            isRecovering.set(false);
            return;
        }
        log.info("Восстановление запущено: очередь={}, буфер={}, CircuitBreaker={}, recoveryPhase={}.",
                writeQueue.size(), recoveryBuffer.size(), cb.getState(), recoveryPhase);
        recoveryExecutor.submit(this::runRecovery);
    }

    /**
     * Пишет тик в БД
     *
     * @param instant Тик
     */
    @CircuitBreaker(name = "dbWriter", fallbackMethod = "dbFallback")
    public void saveToDb(Instant instant) {
        log.debug("Пишу тик {} в БД.", instant);
        Timer.Sample sample = Timer.start();
        long start = System.currentTimeMillis();
        try {
            repository.save(new TimeRecord(instant));
            databaseWriteCounter.increment();
        } finally {
            sample.stop(databaseWriteTimer);
        }
        long diff = System.currentTimeMillis() - start;
        if (diff > slowInsertThreshold) {
            log.warn("Медленная запись в БД: {} мс (тик {}).", diff, instant);
        } else {
            log.debug("Тик {} записан в БД ({} мс).", instant, diff);
        }
    }

    /**
     * Обработка проблемы с БД
     *
     * @param instant Тик
     * @param t Ошибка
     */
    @SuppressWarnings("unused")
    public void dbFallback(Instant instant, Throwable t) {
        databaseFailureCounter.increment();
        log.error("Ошибка записи в БД -> пишем в буфер: {}. Причина: {}",
                instant, t.getMessage());
        // Переводим сервис в режим "только буфер" чтобы соблюсти хронологический порядок:
        // новый тик не может попасть в БД раньше неуспешного instant-а.
        setRecoveryPhase(RecoveryPhase.BUFFERING, "обнаружена ошибка записи в БД");
        recoveryBuffer.addLast(instant);
        log.debug("Тик {} добавлен в буфер (размер={}).", instant, recoveryBuffer.size());
        triggerRecoveryIfNeeded();
    }

    /**
     * Тушим экзекьютеры
     */
    @PreDestroy
    public void shutdown() {
        shutdown = true;
        for (ExecutorService ex : new ExecutorService[]{writerExecutor, recoveryExecutor}) {
            if (ex != null) {
                ex.shutdown();
                try {
                    if (!ex.awaitTermination(10, TimeUnit.SECONDS)) {
                        ex.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    ex.shutdownNow();
                    Thread.currentThread().interrupt();
                }
            }
        }
        // Сливаем все остатки в файл
        serializeBuffersToFile();
    }

    public int getWriteQueueSize() {
        return writeQueue.size();
    }

    public int getRecoveryBufferSize() {
        return recoveryBuffer.size();
    }

    /**
     * Проверяет необходимость восстановления
     *
     * @param cb CircuitBreaker
     * @param hasRecoveryBuffer Присутствие тиков в буфере
     * @return boolean
     */
    private boolean isShouldRecover(io.github.resilience4j.circuitbreaker.CircuitBreaker cb, boolean hasRecoveryBuffer) {
        boolean cbNotClosed = cb.getState() != CLOSED;
        boolean queueAndInRecovery = !writeQueue.isEmpty() && recoveryPhase != RecoveryPhase.NORMAL;
        // Если circuit breaker не CLOSED и есть элементы в очереди, запускаем восстановление
        // (БД недоступна, но тики еще в очереди, нужно их перелить в буфер и попытаться записать)
        return hasRecoveryBuffer || cbNotClosed || queueAndInRecovery;
    }

    /**
     * Основная обработка очереди
     */
    private void writerLoop() {
        while (!shutdown) {
            try {
                Instant instant = writeQueue.poll(1, TimeUnit.SECONDS);
                if (instant == null) continue;

                // Если БД была нестабильна или есть отложенные данные,
                // мы не можем писать новые тики напрямую в БД - нарушим порядок.
                if (recoveryPhase != RecoveryPhase.NORMAL || !recoveryBuffer.isEmpty() || isRecovering.get()) {
                    recoveryBuffer.addLast(instant);
                    log.debug("Тик {} добавлен в буфер (recoveryPhase={}, очередь={}, буфер={}).",
                            instant, recoveryPhase, writeQueue.size(), recoveryBuffer.size());
                    continue;
                }

                try {
                    // Отслеживаем время выполнения для адаптивной буферизации
                    // Предотвращает рост очереди при медленных, но успешных запросах к БД.
                    // Если запрос занимает больше adaptiveBufferThreshold, переключаемся на режим буферизации.
                    long startTime = System.currentTimeMillis();
                    saveToDb(instant);
                    long diffTime = System.currentTimeMillis() - startTime;

                    if (diffTime > adaptiveBufferThreshold) {
                        log.warn("Медленный запрос к БД ({} мс > {} мс), переключаемся на буферизацию",
                                diffTime, adaptiveBufferThreshold);
                        setRecoveryPhase(RecoveryPhase.BUFFERING,
                                String.format("медленные запросы к БД (%d мс > %d мс)", diffTime, adaptiveBufferThreshold));
                        triggerRecoveryIfNeeded();
                    }
                } catch (Exception e) {
                    // Если CircuitBreaker еще закрыт и исключение не обработалось через fallback,
                    // обрабатываем ошибку здесь: добавляем тик в буфер и запускаем восстановление
                    databaseFailureCounter.increment();
                    log.error("Ошибка записи в БД (не обработано fallback), пишем тик в буфер: {}. Причина: {}",
                            instant, e.getMessage());
                    setRecoveryPhase(RecoveryPhase.BUFFERING, "обнаружена ошибка записи в БД (не обработано fallback)");
                    recoveryBuffer.addLast(instant);
                    log.debug("Тик {} добавлен в буфер ({}).", instant, recoveryBuffer.size());
                    triggerRecoveryIfNeeded();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Поток записи прерван.");
                break;
            }
        }
    }

    /**
     * Проверяет, доступна ли база данных для чтения.
     * БД считается недоступной, если CircuitBreaker не в состоянии CLOSED
     * или сервис находится в режиме буферизации/восстановления.
     */
    public boolean isDatabaseAvailable() {
        var cb = circuitBreakerRegistry.circuitBreaker("dbWriter");
        boolean circuitClosed = cb.getState() == CLOSED;
        boolean inNormalPhase = recoveryPhase == RecoveryPhase.NORMAL;
        return circuitClosed && inNormalPhase;
    }

    /**
     * Запуск потока восстановления
     */
    private void triggerRecoveryIfNeeded() {
        if (isRecovering.compareAndSet(false, true)) {
            log.info("Запуск восстановления (очередь={}, буфер={}).",
                    writeQueue.size(), recoveryBuffer.size());
            recoveryExecutor.submit(this::runRecovery);
        }
    }

    /**
     * Запуск восстановления
     */
    private void runRecovery() {
        try {
            log.info("Восстановление начато (очередь={}, буфер={}).", writeQueue.size(), recoveryBuffer.size());

            // Блокируем прямые записи в БД из writerLoop
            setRecoveryPhase(RecoveryPhase.BUFFERING, "идёт восстановление");

            // Переливаем весь writeQueue в конец recoveryBuffer чтобы новые шли после старых
            List<Instant> temp = new ArrayList<>();
            writeQueue.drainTo(temp);
            recoveryBuffer.addAll(temp);
            log.info("Тики из очереди перелиты в буфер (перелито={}, очередь={}, буфер={}).",
                    temp.size(), writeQueue.size(), recoveryBuffer.size());

            setRecoveryPhase(RecoveryPhase.DRAINING_BUFFER, "слив буфера восстановления в БД");
            drainRecoveryBuffer();

            if (recoveryBuffer.isEmpty()) {
                setRecoveryPhase(RecoveryPhase.NORMAL, "буфер восстановления пуст, БД доступна");
                log.info("Восстановление завершено успешно.");
            } else {
                // БД всё ещё нестабильна: оставляем режим буферизации до следующей попытки
                setRecoveryPhase(RecoveryPhase.BUFFERING, "не удалось слить буфер полностью");
                log.warn("Восстановление приостановлено: осталось тикoв в буфере={}.", recoveryBuffer.size());
            }
        } catch (Exception e) {
            log.error("Ошибка восстановления.", e);
            setRecoveryPhase(RecoveryPhase.BUFFERING, "ошибка восстановления");
        } finally {
            isRecovering.set(false);
        }
    }

    /**
     * Переливаем из буфера в БД
     */
    private void drainRecoveryBuffer() {
        Instant instant;
        int fastWrites = 0;                // Счетчик последовательных быстрых записей
        final int fastWritesThreshold = 5; // Количество быстрых записей для возврата в нормальный режим

        while ((instant = recoveryBuffer.pollFirst()) != null) {
            try {
                log.debug("Восстановление: пишем тик {} в БД (буфер осталось={}).", instant, recoveryBuffer.size());

                // Время выполнения для проверки восстановления производительности
                long startTime = System.currentTimeMillis();
                repository.save(new TimeRecord(instant));
                long diffTime = System.currentTimeMillis() - startTime;
                databaseWriteCounter.increment();

                // Если запросы снова стали быстрыми, увеличиваем счетчик
                if (diffTime <= adaptiveBufferThreshold) {
                    fastWrites++;
                    // Если несколько записей подряд были быстрыми, можем вернуться в нормальный режим
                    // Но только если буфер почти пуст, чтобы не нарушить порядок
                    if (fastWrites >= fastWritesThreshold && recoveryBuffer.size() < 10) {
                        log.info("Запросы к БД снова быстрые - возвращаю нормальный режим");
                    }
                } else {
                    // Если запрос снова медленный, сбрасываем счетчик
                    fastWrites = 0;
                    log.debug("Запросы все еще медленные, продолжаем буферизацию");
                }
            } catch (Exception e) {
                databaseFailureCounter.increment();
                log.error("Ошибка записи тика {} в БД, возвращаю в начало буфера. Причина: {}",
                        instant, e.getMessage());
                // Возвращаем неудавшийся тик в начало буфера - сохраняем порядок остальных элементов
                recoveryBuffer.addFirst(instant);
                fastWrites = 0; // Сбрасываем счетчик при ошибке
                return;
            }
        }
    }


    /**
     * Все что мы не успели закинуть в БД при завершении приложения - скидываем в файл, чтобы не потерять данные
     */
    private void serializeBuffersToFile() {
        List<Instant> pending = new ArrayList<>();

        // Сначала старые
        Instant instant;
        while ((instant = recoveryBuffer.pollFirst()) != null) {
            pending.add(instant);
        }

        // Потом новые из writeQueue
        List<Instant> queuePending = new ArrayList<>();
        writeQueue.drainTo(queuePending);
        pending.addAll(queuePending);

        Path pfPath = Path.of(pendingFilePath);
        if (pending.isEmpty()) {
            // Если данных нет - выпиливаем файл если он существует
            try {
                if (Files.exists(pfPath)) {
                    Files.delete(pfPath);
                    log.info("Файл {} удален, так как нет незаписанных данных.", pfPath);
                }
            } catch (IOException e) {
                log.warn("Не удалось удалить файл {}.", pendingFilePath, e);
            }
            return;
        }

        try {
            Path parentDir = pfPath.getParent();
            if (parentDir != null && !Files.exists(parentDir)) {
                Files.createDirectories(parentDir);
            }

            String json = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(
                    pending.stream().map(Instant::toString).toList());
            Files.writeString(pfPath, json);
            log.info("Сохранено {} неотправленных тикoв в файл {}.", pending.size(), pfPath.toAbsolutePath());
        } catch (JsonProcessingException e) {
            log.error("Не удалось сериализовать буфер.", e);
        } catch (IOException e) {
            log.error("Не удалось записать буфер в файл {}.", pfPath, e);
        }
    }

    /**
     * Меняем фазу
     *
     * @param newPhase Новая фаза
     * @param reason Основание
     */
    private void setRecoveryPhase(RecoveryPhase newPhase, String reason) {
        RecoveryPhase oldPhase = this.recoveryPhase;
        if (oldPhase == newPhase) return;

        this.recoveryPhase = newPhase;
        if (newPhase == RecoveryPhase.NORMAL) {
            log.info("Режим работы: {} -> {} ({}).", oldPhase, newPhase, reason);
        } else {
            log.warn("Режим работы: {} -> {} ({}).", oldPhase, newPhase, reason);
        }
    }
}
