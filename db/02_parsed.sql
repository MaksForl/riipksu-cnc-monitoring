-- =====================================================================
-- Схема БД, часть 2: разобранные данные стендов ЧПУ.
-- Заполняются сборщиком при каждом опросе (из raw_json), а для уже
-- накопленных сырых данных — скриптом collector/reparse.py.
-- Запуск:  mysql -u root -p < db/02_parsed.sql
-- =====================================================================
USE cnc_monitoring;

-- ---------------------------------------------------------------------
-- 7. cnc_state — состояние стенда на момент опроса.
--    Времена хранятся в секундах, статус и режим — единым кодом
--    (Run, Error, Auto, ...) и в исходном виде (_raw).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cnc_state (
  id                     BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  raw_id                 BIGINT UNSIGNED   NOT NULL UNIQUE,
  machine_id             SMALLINT UNSIGNED NOT NULL,
  ts                     DATETIME(3)       NOT NULL,
  core_time_total_s      INT UNSIGNED  NULL,   -- Время работы ядра (всего)
  core_time_current_s    INT UNSIGNED  NULL,   -- Время работы ядра (текущее)
  core_restarts          INT UNSIGNED  NULL,   -- Количество перезапусков ядра
  channels_count         TINYINT UNSIGNED NULL,
  channel_time_total_s   INT UNSIGNED  NULL,   -- Время работы канала (всего)
  channel_time_current_s INT UNSIGNED  NULL,   -- Время работы канала (текущее)
  channel_status         VARCHAR(30)   NULL,   -- Статус канала (код)
  channel_status_raw     VARCHAR(50)   NULL,
  channel_mode           VARCHAR(30)   NULL,   -- Режим канала (код)
  channel_mode_raw       VARCHAR(50)   NULL,
  program_time_s         INT UNSIGNED  NULL,   -- Время работы программы
  program_percent        DECIMAL(5,2)  NULL,   -- Процент выполнения программы
  program                VARCHAR(255)  NULL,   -- Программа
  has_error              TINYINT(1)    NOT NULL DEFAULT 0,
  CONSTRAINT fk_state_raw     FOREIGN KEY (raw_id)     REFERENCES raw_json(id),
  CONSTRAINT fk_state_machine FOREIGN KEY (machine_id) REFERENCES machine(id),
  INDEX ix_state_machine_ts (machine_id, ts)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- 8. cnc_axis — положения осей по каналам на момент опроса
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cnc_axis (
  state_id    BIGINT UNSIGNED  NOT NULL,
  channel     TINYINT UNSIGNED NOT NULL,
  axis        VARCHAR(10)      NOT NULL,
  position_mm DOUBLE           NULL,
  PRIMARY KEY (state_id, channel, axis),
  CONSTRAINT fk_axis_state FOREIGN KEY (state_id) REFERENCES cnc_state(id)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- 9. cnc_error — ошибки из раздела «Ошибка_N» ответа стенда
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cnc_error (
  id             BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  state_id       BIGINT UNSIGNED   NOT NULL,
  machine_id     SMALLINT UNSIGNED NOT NULL,
  ts             DATETIME(3)       NOT NULL,   -- когда зафиксировал сборщик
  error_index    TINYINT UNSIGNED  NOT NULL,   -- N из «Ошибка_N»
  channel        TINYINT UNSIGNED  NULL,       -- Ошибка на канале
  error_number   VARCHAR(20)       NULL,       -- Номер ошибки
  error_time_cnc DATETIME          NULL,       -- Время (по часам ЧПУ)
  error_text     VARCHAR(500)      NULL,       -- Текст
  description    VARCHAR(500)      NULL,       -- Описание
  action         VARCHAR(200)      NULL,       -- Что сделать
  CONSTRAINT fk_err_state   FOREIGN KEY (state_id)   REFERENCES cnc_state(id),
  CONSTRAINT fk_err_machine FOREIGN KEY (machine_id) REFERENCES machine(id),
  INDEX ix_err_machine_ts (machine_id, ts)
) ENGINE=InnoDB;

-- Проверка:
--   SELECT machine_id, channel_status, channel_mode, program, program_percent, ts
--   FROM cnc_state ORDER BY id DESC LIMIT 10;
