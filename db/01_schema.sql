-- =====================================================================
-- Проект: мониторинг стендов ЧПУ (РиИПКСУ, ЛР 2–4)
-- Схема БД, часть 1: справочники и «сырые» данные сбора.
-- СУБД: MySQL 8.x (подойдёт и 5.7.8+, где есть тип JSON)
-- Запуск:  mysql -u root -p < db/01_schema.sql   (или выполнить в Workbench)
-- =====================================================================

CREATE DATABASE IF NOT EXISTS cnc_monitoring
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE cnc_monitoring;

-- ---------------------------------------------------------------------
-- 1. machine — оборудование (источники данных о станках)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS machine (
  id             SMALLINT UNSIGNED PRIMARY KEY,
  code           VARCHAR(20)  NOT NULL UNIQUE,
  name           VARCHAR(100) NOT NULL,
  source_type    ENUM('json','mqtt','opcua') NOT NULL,
  source_address VARCHAR(255) NOT NULL
) ENGINE=InnoDB;

INSERT IGNORE INTO machine (id, code, name, source_type, source_address) VALUES
  (3,   'id3',        'Стенд набора тестовых программ (id3)', 'json',  'https://cnc.kovalev.team/get/3'),
  (5,   'id5',        'Стенд гравировального станка (id5)',   'json',  'https://cnc.kovalev.team/get/5'),
  (100, 'demo_lathe', 'Демо ЧПУ токарного станка',            'mqtt',  '91.240.87.171:1883'),
  (200, 'opcua',      'Сервер OPC UA',                        'opcua', 'задаётся в .env');

-- ---------------------------------------------------------------------
-- 2. topic_map — справочник MQTT-топиков: к какому оборудованию
--    относится топик и какую величину передаёт.
--    Сборщик подписывается ровно на топики из этой таблицы.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topic_map (
  topic       VARCHAR(100) PRIMARY KEY,
  machine_id  SMALLINT UNSIGNED NULL,
  quantity    VARCHAR(30)  NOT NULL,
  unit        VARCHAR(10)  NULL,
  description VARCHAR(150) NULL,
  CONSTRAINT fk_topic_machine FOREIGN KEY (machine_id) REFERENCES machine(id)
) ENGINE=InnoDB;

INSERT IGNORE INTO topic_map (topic, machine_id, quantity, unit, description) VALUES
  ('demodata/temp',            NULL, 'temperature',     '°C', 'Демо-датчик температуры'),
  ('demodata/hump',            NULL, 'humidity',        '%',  'Демо-датчик влажности'),
  ('cncmqtt/temp',             100,  'temperature',     '°C', 'Демо ЧПУ: температура'),
  ('cncmqtt/hump',             100,  'humidity',        '%',  'Демо ЧПУ: влажность'),
  ('cnc/lathe/x',              100,  'axis_x',          'мм', 'Демо ЧПУ: координата X'),
  ('cnc/lathe/z',              100,  'axis_z',          'мм', 'Демо ЧПУ: координата Z'),
  ('cnc/lathe/program',        100,  'program',         NULL, 'Демо ЧПУ: имя программы'),
  ('cnc/lathe/programpercent', 100,  'program_percent', '%',  'Демо ЧПУ: процент выполнения'),
  ('sensor/t3',                3,    'temperature',     '°C', 'Датчик у стенда id3: температура'),
  ('sensor/h3',                3,    'humidity',        '%',  'Датчик у стенда id3: влажность'),
  ('sensor/t5',                5,    'temperature',     '°C', 'Датчик у стенда id5: температура'),
  ('sensor/h5',                5,    'humidity',        '%',  'Датчик у стенда id5: влажность');

-- ---------------------------------------------------------------------
-- 3. mqtt_message — все принятые MQTT-сообщения
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mqtt_message (
  id        BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  ts        DATETIME(3)   NOT NULL,
  topic     VARCHAR(100)  NOT NULL,
  payload   VARCHAR(1000) NOT NULL,
  value_num DOUBLE        NULL,          -- число, если payload числовой
  CONSTRAINT fk_msg_topic FOREIGN KEY (topic) REFERENCES topic_map(topic),
  INDEX ix_msg_topic_ts (topic, ts),
  INDEX ix_msg_ts (ts)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- 4. raw_json — «сырой» ответ стенда при каждом опросе.
--    Хранится целиком: разбор на поля выполняется отдельно и может
--    быть повторён, данные при этом не теряются.
--    http_ok = 0 — запрос не прошёл (нет связи со стендом).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw_json (
  id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  ts          DATETIME(3)       NOT NULL,
  machine_id  SMALLINT UNSIGNED NOT NULL,
  http_ok     TINYINT(1)        NOT NULL,
  http_status SMALLINT          NULL,
  latency_ms  INT               NULL,
  payload     JSON              NULL,
  error_text  VARCHAR(500)      NULL,
  CONSTRAINT fk_raw_machine FOREIGN KEY (machine_id) REFERENCES machine(id),
  INDEX ix_raw_machine_ts (machine_id, ts)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- 5. opcua_value — значения узлов OPC UA (заполняется, если подключим)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS opcua_value (
  id           BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  ts           DATETIME(3)       NOT NULL,
  machine_id   SMALLINT UNSIGNED NOT NULL,
  node_id      VARCHAR(255)      NOT NULL,
  display_name VARCHAR(150)      NULL,
  value_num    DOUBLE            NULL,
  value_text   VARCHAR(500)      NULL,
  CONSTRAINT fk_opc_machine FOREIGN KEY (machine_id) REFERENCES machine(id),
  INDEX ix_opc_node_ts (node_id, ts)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- 6. event — журнал событий: ошибки, офлайн/онлайн, нет связи,
--    отметка об отправке уведомления
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS event (
  id          BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  ts          DATETIME(3)       NOT NULL,
  machine_id  SMALLINT UNSIGNED NOT NULL,
  event_type  ENUM('error','error_cleared','offline','online',
                   'no_connection','connection_restored') NOT NULL,
  details     VARCHAR(500)      NULL,
  notified    TINYINT(1)        NOT NULL DEFAULT 0,
  CONSTRAINT fk_event_machine FOREIGN KEY (machine_id) REFERENCES machine(id),
  INDEX ix_event_machine_ts (machine_id, ts)
) ENGINE=InnoDB;

-- Таблицы разобранных данных ЧПУ (cnc_state, cnc_axis) будут в
-- db/02_parsed.sql — после того как посмотрим структуру JSON стендов.

-- Быстрая проверка, что сбор идёт:
--   SELECT topic, COUNT(*), MAX(ts) FROM mqtt_message GROUP BY topic;
--   SELECT machine_id, http_ok, COUNT(*), MAX(ts) FROM raw_json GROUP BY machine_id, http_ok;
