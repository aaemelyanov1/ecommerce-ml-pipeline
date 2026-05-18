# Курсовой проект по анализу больших данных: E-Commerce ML Pipeline
### (Airflow + Spark + ClickHouse + Grafana)

Проект моделирует production-пайплайн дата-инженера/ML-инженера в интернет-магазине:

- **Apache Airflow** оркестрирует загрузку исторических данных, потоковую поставку новых заказов и периодическое переобучение модели.
- **ClickHouse** хранит сырые заказы, коэффициенты модели и метрики качества.
- **Apache Spark** (кластер из 3 узлов) распределённо обучает линейную регрессию для прогноза суммы чека, оценивает RMSE и сохраняет результаты обратно в ClickHouse.
- **Grafana** визуализирует ключевые бизнес-метрики и ML-метрики, а также отправляет алерты при отклонениях.

---

# Структура проекта

```text
Coursework/
├── docker-compose.yml
├── Dockerfile.spark                    # кастомный образ Spark с numpy
├── data/
│   └── Online Retail.xlsx              # датасет
├── airflow/
│   └── dags/
│       ├── retry_demo_dag.py           # демонстрация retry
│       ├── init_historical_data.py     # загрузка 80% данных в ClickHouse
│       └── stream_orders.py            # стриминг оставшихся 20%
├── spark/
│   ├── regression.py                   # обучение линейной регрессии, расчёт RMSE
│   └── jars/
│       ├── clickhouse-jdbc-0.6.0.jar
│       └── clickhouse-native-jdbc-shaded-2.6.0.jar
├── init-scripts/
│   └── clickhouse-init.sql             # создание таблиц orders, model_coeffs, model_metrics
├── grafana/
│   ├── provisioning/                   # автонастройка источника данных и дашборда
│   └── dashboards/
│       └── ecommerce-ml-monitoring.json
└── README.md
```

---

# Подготовка

## 1. JDBC-драйверы Spark

Скачайте два JAR-файла и поместите их в папку `spark/jars/`:

- [clickhouse-jdbc-0.6.0.jar](https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.6.0/clickhouse-jdbc-0.6.0.jar)
- [clickhouse-native-jdbc-shaded-2.6.0.jar](https://repo1.maven.org/maven2/com/github/housepower/clickhouse-native-jdbc-shaded/2.6.0/clickhouse-native-jdbc-shaded-2.6.0.jar)

---

## 2. Датасет Online Retail

1. Скачайте датасет:
   https://archive.ics.uci.edu/static/public/352/online+retail.zip

2. Распакуйте архив.

3. Поместите файл `Online Retail.xlsx` в папку:

```text
Project/data/
```

---

# Запуск

Из корневой папки `Coursework` выполните:

```powershell
docker-compose up -d --build
```

Дождитесь запуска всех контейнеров (1–3 минуты).

Проверьте статус:

```powershell
docker ps
```

Все сервисы должны быть в статусе `Up`.

---

# Проверка работы

## 1. Airflow — демонстрация retry

Откройте:

```text
http://localhost:8080
```

Логин и пароль одинаковые:

```text
admin
```

Запустите DAG `retry_demo`

Что произойдёт:

- `always_success` выполнится сразу успешно.
- `fail_until_retry` упадёт три раза.
- На четвёртой попытке задача завершится успешно.

---

## 2. Загрузка исторических данных

В Airflow запустите DAG `init_historical`

DAG загрузит первые 80% датасета (отсортированных по времени) в таблицу `orders`.

Проверка количества записей:

```powershell
docker exec -it clickhouse clickhouse-client --query "SELECT count() FROM orders"
```

---

## 3. Потоковая поставка заказов

Включите DAG `stream_orders`

Он каждые 2 минуты будет добавлять небольшие порции данных из оставшихся 20% датасета, имитируя реальный поток заказов.

Повторно проверяйте количество записей:

```powershell
docker exec -it clickhouse clickhouse-client --query "SELECT count() FROM orders"
```

---

## 4. Spark — обучение модели и расчёт RMSE

Убедитесь, что Spark-кластер работает:

```text
http://localhost:8081
```

Запустите обучение модели:

```powershell
docker exec -it spark-master spark-submit `
  --master spark://spark-master:7077 `
  --jars /opt/spark-apps/jars/clickhouse-jdbc-0.6.0.jar,/opt/spark-apps/jars/clickhouse-native-jdbc-shaded-2.6.0.jar `
  --num-executors 3 `
  --executor-cores 1 `
  --executor-memory 1g `
  /opt/spark-apps/regression.py
```

Проверка коэффициентов модели:

```powershell
docker exec -it clickhouse clickhouse-client --query "SELECT * FROM model_coeffs ORDER BY train_time DESC LIMIT 1"
```

Проверка RMSE:

```powershell
docker exec -it clickhouse clickhouse-client --query "SELECT * FROM model_metrics ORDER BY train_time DESC LIMIT 1"
```

---

## 5. Отказоустойчивость Spark

Запустите обучение с дополнительной задержкой:

```powershell
docker exec -it spark-master spark-submit `
  --master spark://spark-master:7077 `
  --jars /opt/spark-apps/jars/clickhouse-jdbc-0.6.0.jar,/opt/spark-apps/jars/clickhouse-native-jdbc-shaded-2.6.0.jar `
  --num-executors 3 `
  --executor-cores 1 `
  --executor-memory 1g `
  /opt/spark-apps/regression.py --long
```

Во время выполнения остановите один из worker-узлов:

```powershell
docker stop coursework-spark-worker-3-1
```

В Spark Master UI:

```text
http://localhost:8081
```

вы увидите:

- исчезновение worker’а;
- перезапуск задач на оставшихся узлах;
- успешное завершение приложения.

---

## 6. Grafana — дашборд и алерты

Откройте:

```text
http://localhost:3000
```

Логин и пароль одинаковые:

```text
admin
```

Дашборд `E-Commerce ML Monitoring` загрузится автоматически.

---

# Что отображается в Grafana

- поток заказов по времени;
- распределение заказов по странам;
- средний чек по часам;
- история RMSE модели;
- последние коэффициенты модели.

---

# Настроенные алерты

## Алерт 1

Срабатывает, если:

```text
среднее число заказов за 5 минут < 1
```

## Алерт 2

Срабатывает, если:

```text
RMSE последней модели > 1000
```

Алерты отображаются на дашборде и могут быть подключены к email/Telegram уведомлениям.

---

# Остановка проекта

```powershell
docker-compose down -v
```

---

# Требования

- Docker Desktop
- Минимум 8 ГБ RAM для Docker
- Порты `8080`, `8081`, `3000`, `8123`, `9000` должны быть свободны