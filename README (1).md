# Fraud Transactions — Polars Pipeline

Этот репозиторий демонстрирует типичный пайплайн подготовки и анализа транзакций для задач антифрода на **Polars**.

## Датасеты

### `transaction_fraud_data.parquet`
Анонимизированные реальные транзакции, включающие легитимные и мошеннические операции.  
**Ключевые особенности:** разнообразные категории, страны и валюты; профиль клиента; признаки, полезные для ML (скорость операций, риск вендора, присутствие карты, отпечатки устройств и пр.).

**Схема (основные поля):**

| Поле | Описание | Тип |
|------|----------|-----|
| `transaction_id` | Уникальный идентификатор транзакции | String |
| `customer_id` | Идентификатор клиента | String |
| `card_number` | Маскированный номер карты | Int64 |
| `timestamp` | Дата и время транзакции | Datetime(us) |
| `vendor_category` | Категория вендора (Розница, Путешествия…) | String |
| `vendor_type` | Тип вендора (онлайн/оффлайн/…) | String |
| `vendor` | Название вендора | String |
| `amount` | Сумма операции (в валюте операции) | Float64 |
| `currency` | Валюта (USD, EUR, JPY, …) | String |
| `country`, `city`, `city_size` | География | String |
| `card_type` | Тип карты (Basic Credit / Gold…) | String |
| `is_card_present` | Карта физически присутствовала (POS) | Boolean |
| `device`, `channel`, `device_fingerprint`, `ip_address` | Технические признаки | String |
| `is_outside_home_country` | Вне страны клиента | Boolean |
| `is_high_risk_vendor` | Рискованная категория | Boolean |
| `is_weekend` | Выходной день | Boolean |
| `last_hour_activity` | Структура активности за последний час | Struct |
| `is_fraud` | Метка мошенничества | Boolean |

Структура `last_hour_activity`:
- `num_transactions`: Int64 — кол-во транзакций,
- `total_amount`: Float64 — сумма,
- `unique_merchants`: Int64 — уникальные мерчанты,
- `unique_countries`: Int64 — уникальные страны,
- `max_single_amount`: Float64 — максимальная транзакция.

### `historical_currency_exchange.parquet`
Вспомогательные данные по обменным курсам относительно **USD** за период `2024‑09‑30 … 2024‑10‑30`.

| Поле | Описание | Тип |
|------|----------|-----|
| `date` | Дата курса | Date |
| `AUD`, `BRL`, `CAD`, `EUR`, `GBP`, `JPY`, `MXN`, `NGN`, `RUB`, `SGD`, `USD` | Курс к USD | Float64/Int64 |

> **Важно:** В коде предполагается конвенция «**сколько единиц валюты за 1 USD**». Тогда перевод в USD: `amount_usd = amount / rate`. Если у вас хранится «сколько USD за 1 единицу валюты», используйте `amount * rate`.

---

## Скрипт: `fraud_analysis_polars.py`

Решает следующие задачи:

1. **Загрузка** транзакций и курсов, выделение `date_only` из `timestamp`.
2. **Преобразование курсов** из wide → long (`date_only`, `currency`, `rate`), чтобы можно было просто делать join по `(date_only, currency)`.
3. **As‑of join**:
   - Сначала `strategy="backward"` — берём последний известный курс на дату или раньше.
   - Затем для пропусков — `strategy="forward"` (первый будущий курс).
4. **Конвертация суммы в USD** → `amount_usd`.
5. **Нормализация города** → `city_norm`, маска валидных городов.
6. **Маски фастфуда**: строгая (`fast_food`), широкая (contains `fast` или `food`), ключевые слова по вендору.
7. **Вычисление метрик (1–10)**:
   - 1) Топ‑5 стран по количеству мошенничества.
   - 2) Доля мошенничества среди high‑risk вендоров.
   - 3) Среднее число транзакций на клиента в час.
   - 4) Город с наибольшим средним чеком (USD).
   - 5) Аналогично для фастфуда (со строгой/широкой/keyword маской).
   - 6–9) Средние и стандартные отклонения чеков для fraud/non‑fraud.
   - 10) Кол-во «опасных» клиентов: медиана `unique_merchants` > 95‑го перцентиля по медианам.

---

## Установка и запуск

### Вариант A: pip
```bash
python -m pip install polars pyarrow
python fraud_analysis_polars.py
```

### Вариант B: Jupyter
```bash
python -m pip install polars pyarrow notebook
jupyter notebook
```
Создайте ноутбук и импортируйте функции или выполните команды по аналогии со скриптом.

> **Windows + Python 3.13:** если установка зависимостей падает с ошибкой C++ компилятора, установите *Visual Studio Build Tools* (Desktop development with C++) или используйте Python 3.12 в отдельном `venv`.

---

## Трюки и советы

- Для очень больших файлов используйте ленивую загрузку:
  ```python
  df = pl.scan_parquet("transaction_fraud_data.parquet")  # .lazy()
  ```
  И в конце `.collect()` для выполнения графа вычислений.

- Следите за направлением курсов! При неверной конвенции суммы в USD будут искажены.

- Нормализация категорий/городов: можно добавить словари соответствий (например, "СПб" → "Санкт‑Петербург").

---

## Структура вывода

Скрипт печатает десять строк с ответами:
```
1. <top-5 countries, comma-separated>
2. <share of fraud among high-risk vendors>
3. <avg tx per client per hour>
4. <city with max avg USD check>
5. <city for fast-food with max avg USD check>
6. <avg non-fraud USD>
7. <std non-fraud USD (ddof=1)>
8. <avg fraud USD>
9. <std fraud USD (ddof=1)>
10. <dangerous clients count>
```

---

## Лицензия и данные

Данные анонимизированы. Используйте их только в учебных и исследовательских целях.
