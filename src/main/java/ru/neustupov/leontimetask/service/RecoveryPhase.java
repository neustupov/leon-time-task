package ru.neustupov.leontimetask.service;

public enum RecoveryPhase {
    NORMAL,           // Обычная запись в БД из writeQueue
    BUFFERING,        // Буферизация, в очередь ничего не пишем
    DRAINING_BUFFER   // Слив буфера в БД
}
