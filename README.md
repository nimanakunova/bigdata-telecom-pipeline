# Big Data конвейер по абонентской базе оператора связи

Big Data часть командного мини-проекта «Big Data & ML-аналитика абонентской базы оператора».
Конвейер на PySpark (Hadoop/YARN, HDFS) и Hive превращает сырые таблицы оператора связи
(профили абонентов, устройства, недельная выручка) в очищенные данные и четыре готовых
датасета для ML-части проекта: прогноз выручки, прогноз снижения выручки, поиск аномалий
и восстановление профиля абонента.

## Содержание

- [Данные](#данные)
- [Шаги конвейера](#шаги-конвейера)
- [Датасеты на выходе](#датасеты-на-выходе)
- [Запуск](#запуск)
- [Hive: таблицы и контрольные проверки](#hive-таблицы-и-контрольные-проверки)
- [Структура репозитория](#структура-репозитория)

## Данные

Исходные данные: открытый набор Kaggle
[telecom-iot-crm-dataset](https://www.kaggle.com/datasets/krishnacheedella/telecom-iot-crm-dataset).
Сами данные в репозиторий не входят: исходные таблицы содержат миллионы строк, а выходные
датасеты полностью воспроизводятся конвейером.

Номер абонента (`msisdn`) в данных обезличен: это 32-символьный hex-хеш.

| Таблица | Каталог в HDFS | Основные колонки |
|---|---|---|
| crm | `raw/crm` | `msisdn`, `gender`, `year_of_birth`, `system_status`, `mobile_type`, `value_segment` |
| device | `raw/device` | `msisdn`, `imei_tac`, `brand_name`, `model_name`, `os_name`, `os_vendor` |
| rev | `raw/rev` | `msisdn`, `week_number`, `revenue_usd` |

Все пути строятся от домашнего каталога пользователя в HDFS:

```
/user/<пользователь>/cdr_project/
├── raw/        crm, device, rev (CSV с заголовком)
├── clean/      очищенные таблицы (Parquet) и отчёт о качестве dq_report
├── features/   таблица признаков
└── datasets/   итоговые датасеты (Parquet и CSV)
```

Имя пользователя скрипты берут автоматически (`getpass.getuser()`), в коде нет логинов
и адресов кластера.

### Загрузка исходных данных в HDFS

Скачайте CSV-файлы набора с Kaggle и положите каждую таблицу в свой каталог:

```bash
BASE=/user/$USER/cdr_project/raw
hdfs dfs -mkdir -p $BASE/crm $BASE/device $BASE/rev
hdfs dfs -put <файл crm>.csv    $BASE/crm/
hdfs dfs -put <файл device>.csv $BASE/device/
hdfs dfs -put <файл rev>.csv    $BASE/rev/
```

## Шаги конвейера

| Шаг | Скрипт | Что делает | Результат в HDFS |
|---|---|---|---|
| 02 | `scripts/02_profile.py` | Профилирование сырых таблиц: строки, уникальные `msisdn`, пропуски, формат `msisdn`, дубли, значения категорий, год рождения, распределение выручки по неделям, пересечение абонентов между таблицами | только вывод в лог |
| 02b | `scripts/02b_checks.py` | Углублённые проверки: противоречивые записи crm, наборы статусов, согласованность ОС и вендора, кандидат в целевую переменную (отток), выбросы выручки, ссылочная целостность | только вывод в лог |
| 03 | `scripts/03_clean.py` | Очистка и сведение к одной строке на абонента (подробности ниже), отчёт о качестве данных | `clean/crm`, `clean/device`, `clean/rev`, `clean/dq_report` |
| 04 | `scripts/04_features.py` | Признаки абонента по неделям 22–31 и целевые колонки по неделям 32–35, присоединение профиля и устройств | `features/features.parquet`, `features/features_csv` |
| 05 | `scripts/05_datasets.py` | Сборка четырёх датасетов для ML | `datasets/*` |
| 06 | `scripts/06_inspect.py` | Проверка датасетов: размеры, пропуски, корректность лагов и целевой колонки, доля внедрённых аномалий | только вывод в лог |
| 07 | `scripts/07_hive_ddl.py` | Генерирует `hive_tables.hql`: внешние таблицы Hive над датасетами и над сырой crm | файл `hive_tables.hql` в текущем каталоге |
| 08 | `hive/08_hive_checks.hql` | Контрольные запросы в Hive с ожидаемыми значениями | вывод запросов |
| 09 | `scripts/09_stats.py` | Сводная статистика по сырым данным, очистке, датасетам и объёму Parquet и CSV | файл `stats.txt` в текущем каталоге |

### Правила очистки (шаг 03)

**crm**
- удаляются полные дубли строк; колонка `value_segment` удаляется, так как у всех одно значение;
- пол приводится к `Male` / `Female`, пустые и нераспознанные значения становятся `Unknown`;
- год рождения вне 1930–2010 заменяется на null с флагом `yob_invalid`;
- несколько записей одного абонента сводятся в одну строку: пропуски восстанавливаются из
  других записей, противоречия по полу и году рождения помечаются флагами `gender_conflict`,
  `yob_conflict`, `profile_conflict`; несколько статусов дают `MULTIPLE` и признаки
  `n_statuses`, `ever_suspended`; несколько типов тарифа дают `Mixed`.

**device**
- удаляются полные дубли; неизвестный бренд становится `UNKNOWN`;
- семейство ОС `os_family` строится с учётом пустых значений (`unknown_<вендор>`, `unknown`);
- все устройства абонента описываются признаками: число устройств и брендов, наличие
  смартфона, Android, iOS, смена устройства, только кнопочный телефон.

**rev**
- удаляются дубли пары (`msisdn`, неделя);
- пропущенные недели от первой активности до 35-й заполняются нулём с флагом `is_filled`;
- выбросы не удаляются, а помечаются: `outlier_global` (выше 99,9-го перцентиля),
  `spike_local` (выше трёх медиан абонента).

Абоненты без записи в crm или device сохраняются, наличие источника отмечено флагами
`has_crm`, `has_device`. Все правила с числом затронутых строк записываются в `clean/dq_report`.

## Датасеты на выходе

Каталог `datasets/` в HDFS. Каждый датасет сохраняется в Parquet, большинство также в CSV
(один файл, каталог `<имя>_csv`).

### 1. `1_subscriber_features`: прогноз выручки и снижения выручки

Одна строка на абонента, активного хотя бы одну неделю из 22–31.

- признаки выручки по неделям 22–31: `first_week`, `hist_weeks`, `active_weeks`, `zero_weeks`,
  `rev_sum`, `rev_mean`, `rev_mean_active`, `rev_median_active`, `rev_max`, `rev_min_active`,
  `rev_std`, `rev_mean_last4`, `rev_last4_ratio`, `rev_trend`, `n_outliers`, `n_spikes`,
  `weeks_since_active`, `is_new_in_window`;
- профиль: `gender`, `year_of_birth`, `yob_invalid`, `mobile_type`, `system_status`,
  `n_crm_records`, `n_statuses`, `ever_suspended`, `profile_conflict`, `has_crm`;
- устройства: `n_devices`, `n_brands`, `changed_device`, `has_smartphone`, `has_android`,
  `has_ios`, `only_feature_phone`, `os_unknown`, `brands`, `os_families`, `has_device`;
- целевые колонки по неделям 32–35 (стоят в конце таблицы): `target_rev_future`,
  `target_future_active_weeks`, `target_change_ratio`, `target_decline_30`
  (средняя недельная выручка упала на 30% и более).

### 2. `2_weekly_revenue_panel`: недельный прогноз выручки

Одна строка на пару абонент-неделя: `msisdn`, `week`, `revenue`, `is_filled`, `first_week`,
`weeks_since_start`, лаги `lag_1`–`lag_4`, скользящие `roll_mean_4`, `roll_std_4`,
`cum_mean_prev` и целевые `target_next_week`, `target_next_is_filled`.

### 3. `3_weekly_revenue_anomalies`: поиск аномалий

Активные недели абонентов, в которые детерминированно (по хешу абонента и недели) внедрено
около 1% аномалий с известной разметкой:

| `injection_type` | Изменение выручки |
|---|---|
| `spike_strong` | умножение на 3–6 |
| `spike_moderate` | умножение на 1,5–2 |
| `dip` | умножение на 0,05–0,2 |
| `none` | без изменений |

Колонки: `msisdn`, `week`, `revenue` (после внедрения), `revenue_original`, `is_injected`,
`injection_type`, `outlier_global`, `spike_local`.

### 4. `4_profiles_full` и `4_profiles_with_device`: восстановление профиля абонента

Одна строка на абонента из crm: профиль и флаги противоречий (`gender_conflict`,
`yob_conflict`, `profile_conflict`), признаки устройств, сводка выручки
(`rev_active_weeks`, `rev_mean_active`, `rev_std_active`, `has_rev`), а также
`gender_label` (пол только там, где он известен) и `gender_known`.
`4_profiles_full` хранится только в Parquet, `4_profiles_with_device` (абоненты с данными
об устройствах) в Parquet и CSV.

## Запуск

Нужны кластер Hadoop с YARN, Spark (`spark-submit`) и Hive (`hive` или `beeline`).
Исходные данные должны лежать в `/user/$USER/cdr_project/raw` (см. выше).

```bash
./run.sh                    # шаги 03-06: очистка, признаки, датасеты, проверка
./run.sh --with-profile     # сначала профилирование 02 и 02b
./run.sh --export           # в конце выгрузить datasets из HDFS в ./export
./run.sh --help
```

`run.sh` запускает каждый шаг через `spark-submit --master yarn --deploy-mode client`
(4 исполнителя по 2 ядра и 2 ГБ, драйвер 2 ГБ), пишет вывод в `logs/<шаг>.txt` и
`logs/<шаг>.err` и останавливается на первой ошибке, показывая конец лога.

Сводная статистика запускается отдельно, после конвейера:

```bash
spark-submit --master yarn scripts/09_stats.py   # результат в stats.txt
```

## Hive: таблицы и контрольные проверки

```bash
# 1. сгенерировать DDL по фактическим схемам датасетов
spark-submit --master yarn scripts/07_hive_ddl.py      # создаёт hive_tables.hql

# 2. создать базу <пользователь>_cdr и внешние таблицы
hive -f hive_tables.hql

# 3. выполнить контрольные запросы
hive --hivevar db=${USER}_cdr -f hive/08_hive_checks.hql
```

Создаются внешние таблицы `ds1_features`, `ds2_panel`, `ds3_anomalies`, `ds4_profiles`,
`ds4_profiles_dev` (Parquet) и `raw_crm` (CSV через OpenCSVSerde).
Данные остаются в HDFS, таблицы только ссылаются на них.

### Контрольные значения

Ожидаемые значения записаны в самих запросах `hive/08_hive_checks.hql`:

| Проверка | Ожидается |
|---|---|
| ds1: строк / уникальных `msisdn` / доля `target_decline_30` / средняя `target_rev_future` | 137 548 / 137 548 / 0,132 / 44,8 |
| ds2: строк | 1 831 993 |
| ds2: расхождений `lag_1` и `target_next_week` с пересчётом в Hive | 0 / 0 |
| ds3: строк / внедрённых аномалий / внедрено без изменения / изменено без внедрения | 1 704 601 / 17 184 / 0 / 0 |
| ds4: строк / уникальных `msisdn` / `gender_conflict` / `yob_conflict` | 11 249 351 / 11 249 351 / 397 924 / 72 136 |
| ds4: пол | Male 8 690 512, Female 970 431 |
| ds4 с устройствами: строк / пол известен | около 1 581 181 / около 1 359 678 |
| сырая crm: строк / полных дублей / уникальных `msisdn` | около 13,6 млн / 4 339 / 11 249 351 |
| сырая crm: абонентов с несколькими записями | 2 261 863 |

## Структура репозитория

```
.
├── run.sh                    запуск шагов 02-06 одной командой
├── scripts/
│   ├── 02_profile.py         профилирование сырых данных
│   ├── 02b_checks.py         углублённые проверки
│   ├── 03_clean.py           очистка и отчёт о качестве
│   ├── 04_features.py        признаки и целевые колонки
│   ├── 05_datasets.py        четыре датасета для ML
│   ├── 06_inspect.py         проверка датасетов
│   ├── 07_hive_ddl.py        генерация DDL для Hive
│   └── 09_stats.py           сводная статистика
├── hive/
│   └── 08_hive_checks.hql    контрольные запросы
├── .gitignore
└── README.md
```

Файлы, которые появляются при запуске (`logs/`, `export/`, `hive_tables.hql`, `stats.txt`),
в репозиторий не попадают.
