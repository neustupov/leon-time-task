package ru.neustupov.leontimetask.service;

import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ru.neustupov.leontimetask.model.TimeRecord;
import ru.neustupov.leontimetask.repository.TimeRepository;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static io.github.resilience4j.circuitbreaker.CircuitBreaker.State.OPEN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Проверка работы TimeService при отключении базы данных.
 * 1. Шедуллер продюсит тики каждую секунду
 * 2. При рабочей БД тики записываются в БД
 * 3. При падении БД тики буферизуются
 * 4. При восстановлении БД все тики записываются в БД в хронологическом порядке
 * 5. Ничего не теряется
 */
@SpringBootTest
@Testcontainers
class TimeServiceDatabaseFailureIntegrationTest {

    @Container
    static MongoDBContainer mongo = new MongoDBContainer(DockerImageName.parse("mongo:7"));

    @Autowired
    private TimeService timeService;

    @Autowired
    private TimeRepository timeRepository;

    @Autowired
    private CircuitBreakerRegistry circuitBreakerRegistry;

    private String containerId;

    @DynamicPropertySource
    static void mongoProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.mongodb.uri", () -> mongo.getConnectionString() + "/leon_time_db");
    }

    @BeforeEach
    void setUp() {
        timeRepository.deleteAll();
        containerId = mongo.getContainerId();
    }

    @AfterEach
    void tearDown() {
        // Контейнер не на паузе после теста
        try {
            if (containerId != null) {
                unpauseContainer(containerId);
            }
        } catch (Exception e) {
            // Ошибки игнорим
        }
    }

    @Test
    void testDBFailAndRecover() throws Exception {
        // Ждем несколько секунд, чтобы тики начали записываться в БД
        Thread.sleep(5500);

        // Проверяем, что тики начали записываться в БД
        long initialCount = timeRepository.count();
        assertThat(initialCount).isGreaterThan(0);
        System.out.println("Начальное количество записей в БД: " + initialCount);

        // Запоминаем последний timestamp перед паузой
        List<TimeRecord> recordsBeforePause = timeRepository.findAll();
        Instant lastTimestampBeforePause = recordsBeforePause.isEmpty() 
            ? Instant.now() 
            : recordsBeforePause.getLast().timestamp();

        // Останавливаем БД через Docker pause
        System.out.println("Останавливаем БД (pause)...");
        pauseContainer(containerId);

        // Убедимся что БД действительно недоступна.
        // Для этого чекнем несколько параметров, какой то из них должен сработать:
        // - CircuitBreaker открылся
        // - Запросы к БД падают
        // - Буферы начали заполняться
        await().atMost(15, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS).until(() -> {
            var cb = circuitBreakerRegistry.circuitBreaker("dbWriter");
            boolean cbOpen = cb.getState() == OPEN;
            
            // Проверяем, что запросы к БД падают
            boolean dbRequestFails = false;
            try {
                timeRepository.count();
            } catch (Exception e) {
                dbRequestFails = true;
            }
            
            // Проверяем, что буферы начали заполняться
            boolean buffersFilling = timeService.getWriteQueueSize() > 0 || timeService.getRecoveryBufferSize() > 0;

            return cbOpen || dbRequestFails || buffersFilling;
        });
        System.out.println("БД остановлена");

        // Ждем несколько секунд, чтобы тики буферизовались
        Thread.sleep(5500);

        // Проверяем, что тики буферизуются
        int queueSize = timeService.getWriteQueueSize();
        int bufferSize = timeService.getRecoveryBufferSize();
        System.out.println("Размер очереди: " + queueSize + ", размер буфера: " + bufferSize);

        assertThat(queueSize + bufferSize).isGreaterThan(0);

        // Проверяем, что новые записи не попали в БД (БД на паузе)
        long countDurPause;
        try {
            countDurPause = timeRepository.count();
            System.out.println("Количество записей в БД во время паузы: " + countDurPause);
        } catch (Exception e) {
            System.out.println("Запрос к БД во время паузы упал: " + e.getClass().getSimpleName());
            countDurPause = initialCount;
        }
        // Количество не должно увеличиться (или увеличиться минимально из-за задержек)
        assertThat(countDurPause).isLessThanOrEqualTo(initialCount + 2);

        // Включаем БД через Docker unpause
        unpauseContainer(containerId);

        // Ждем, пока БД станет доступна для запросов
        await().atMost(10, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS).until(() -> {
            try {
                timeRepository.count();
                return true;
            } catch (Exception e) {
                return false;
            }
        });
        System.out.println("БД доступна для запросов");

        // Ждем восстановления БД и очистки буферов
        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).until(() -> {
            boolean dbAvailable = timeService.isDatabaseAvailable();
            boolean buffersEmpty = timeService.getWriteQueueSize() == 0 && timeService.getRecoveryBufferSize() == 0;
            return dbAvailable && buffersEmpty;
        });

        System.out.println("БД восстановлена, буферы очищены");

        // Ждем, чтобы убедиться, что все записалось
        Thread.sleep(3000);

        // Проверяем результат
        List<TimeRecord> allRecords = timeRepository.findAll();
        long finalCount = allRecords.size();
        System.out.println("Финальное количество записей в БД: " + finalCount);

        // Проверяем, что количество записей увеличилось
        assertThat(finalCount).isGreaterThan(countDurPause);

        // Проверяем хронологический порядок всех записей
        List<Instant> timestamps = allRecords.stream()
                .map(TimeRecord::timestamp)
                .collect(Collectors.toList());

        assertThat(timestamps).isNotEmpty();
        
        // Проверяем, что все timestamps идут в хронологическом порядке
        for (int i = 1; i < timestamps.size(); i++) {
            Instant prev = timestamps.get(i - 1);
            Instant curr = timestamps.get(i);
            assertThat(curr)
                    .as("Запись %d должна быть позже или равна предыдущей (prev=%s, curr=%s)", 
                        i, prev, curr)
                    .isAfterOrEqualTo(prev);
        }

        // Проверяем, что последний timestamp после паузы больше или равен последнему до паузы
        Instant lastTimestampAfterRecovery = timestamps.getLast();
        assertThat(lastTimestampAfterRecovery)
                .as("Последний timestamp после восстановления должен быть позже или равен последнему до паузы")
                .isAfterOrEqualTo(lastTimestampBeforePause);

        // Проверяем, что буферы пусты
        assertThat(timeService.getWriteQueueSize()).isEqualTo(0);
        assertThat(timeService.getRecoveryBufferSize()).isEqualTo(0);

        // Проверяем, что БД доступна
        assertThat(timeService.isDatabaseAvailable()).isTrue();
    }

    @Test
    void testNoDataLossDBFail() throws Exception {
        
        // Запускаем сервис и ждем несколько тиков
        Thread.sleep(3000);
        
        long countBefore = timeRepository.count();
        assertThat(countBefore).isGreaterThan(0);
        System.out.println("Записей до паузы: " + countBefore);

        // Ставим БД на паузу
        pauseContainer(containerId);
        
        // Убедимся, что БД действительно недоступна
        await().atMost(15, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS).until(() -> {
            var cb = circuitBreakerRegistry.circuitBreaker("dbWriter");
            boolean circuitOpen = cb.getState() == OPEN;

            boolean dbRequestFails = false;
            try {
                timeRepository.count();
            } catch (Exception e) {
                dbRequestFails = true;
            }

            boolean buffersFilling = timeService.getWriteQueueSize() > 0 || timeService.getRecoveryBufferSize() > 0;
            return circuitOpen || dbRequestFails || buffersFilling;
        });

        // Ждем, чтобы накопились тики в буфере
        Thread.sleep(10500);

        int queueSize = timeService.getWriteQueueSize();
        int bufferSize = timeService.getRecoveryBufferSize();
        int totalBuffered = queueSize + bufferSize;
        System.out.println("Тиков в буфере: очередь=" + queueSize + ", буфер=" + bufferSize + ", всего=" + totalBuffered);
        assertThat(totalBuffered).isGreaterThan(5);

        // Восстанавливаем БД
        unpauseContainer(containerId);
        
        // Ждем, пока БД станет доступна для запросов
        await().atMost(10, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS).until(() -> {
            try {
                timeRepository.count();
                return true;
            } catch (Exception e) {
                return false;
            }
        });
        System.out.println("БД доступна для запросов");
        
        // Ждем полного восстановления
        await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).until(() -> {
            return timeService.isDatabaseAvailable()
                    && timeService.getWriteQueueSize() == 0 
                    && timeService.getRecoveryBufferSize() == 0;
        });

        Thread.sleep(2000);

        // Проверяем, что все тики попали в БД
        long countAfter = timeRepository.count();
        System.out.println("Записей после восстановления: " + countAfter);
        
        // Количество записей должно увеличиться минимум на количество буферизованных тиков
        long expectedMinIncrease = totalBuffered - 2;
        assertThat(countAfter)
                .as("Количество записей должно увеличиться минимум на %d (было %d, стало %d)", 
                    expectedMinIncrease, countBefore, countAfter)
                .isGreaterThanOrEqualTo(countBefore + expectedMinIncrease);

        // Проверяем хронологический порядок
        List<TimeRecord> allRecords = timeRepository.findAll();
        List<Instant> timestamps = allRecords.stream()
                .map(TimeRecord::timestamp)
                .toList();

        // Проверяем строгий порядок (каждый следующий >= предыдущего)
        for (int i = 1; i < timestamps.size(); i++) {
            assertThat(timestamps.get(i))
                    .as("Запись %d должна быть >= предыдущей", i)
                    .isAfterOrEqualTo(timestamps.get(i - 1));
        }
    }

    private void pauseContainer(String containerId) throws IOException, InterruptedException {
        ProcessBuilder pb = new ProcessBuilder("docker", "pause", containerId);
        Process process = pb.start();
        int exitCode = process.waitFor();
        if (exitCode != 0) {
            throw new RuntimeException("Failed to pause container: " + containerId + ", exit code: " + exitCode);
        }
    }

    private void unpauseContainer(String containerId) throws IOException {
        ProcessBuilder pb = new ProcessBuilder("docker", "unpause", containerId);
        pb.start();
    }
}
