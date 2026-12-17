# Защита кейса #8 — аккаунт acc-9, тест 100 rps / 5000 платежей / дедлайн 20 c

## 1. Условие кейса

Тест-раннер (bombardier) шлёт на наше приложение **100 платежей в секунду, всего 5000**. Параметр `processingTimeMillis = 20000` — это **дедлайн на каждый платёж**: платёж должен быть полностью обработан за 20 секунд, иначе тест засчитывает пропуск дедлайна.

Параметры аккаунта `acc-9` приложение получает при старте от платёжного провайдера (`GET /external/accounts`) и логирует:

```
PaymentAccountProperties(accountName=acc-9, parallelRequests=50,
    rateLimitPerSec=120, price=30, averageProcessingTime=PT0.5S, enabled=true)
```

Три числа здесь ключевые:
- `parallelRequests = 50` — внешняя система обрабатывает не более 50 наших запросов **одновременно**;
- `rateLimitPerSec = 120` — не более 120 запросов в секунду;
- `averageProcessingTime = 0.5s` — среднее время обработки одного платежа внешней системой.

Обратите внимание на арифметику: 50 слотов × (1 / 0.5 c) = **100 платежей/сек** — ровно столько, сколько шлёт тест. Аккаунт спроектирован под кейс «впритык», без запаса.

## 2. Теория

### 2.1 Блокирующие (синхронные) операции

Операция называется **блокирующей**, если поток, который её вызвал, **пассивно ждёт** результат — он ничего не делает и не может делать ничего другого, пока операция не завершится. Типичные примеры: чтение из TCP-сокета, HTTP-вызов (`httpClient.perform(request)`), `Thread.sleep()`, взятие элемента из `BlockingQueue`.

В нашем приложении главный такой вызов — **блокирующий HTTP-запрос к внешней платёжной системе** (`OkHttp call.execute()` в потоке пула): поток пула отправил запрос и стоит, ждёт ответа ~0.5 секунды. Полезной работы в этот момент он не выполняет.

С «дырками» в утилизации потока есть два способа бороться:
1. **увеличить количество потоков** — пока одни спят, другие работают;
2. **асинхронное программирование** — не занимать поток вовсе, пока ждём.

Кейс посвящён первому способу: как правильно выбрать число потоков.

### 2.2 Сколько нужно потоков: закон Литтла

**Закон Литтла**: среднее число одновременно занятых единиц обслуживания = интенсивность поступления × среднее время обработки:

```
потоки = throughput × latency
```

Пример из теории: вызов занимает 5 с, нужно 12 rps → один поток делает 0.2 запроса/с → нужно 12 / 0.2 = **60 потоков**.

Второй пример: вызов 200 мс, нужно 1000 rps → 200 потоков; а для 10000 rps — уже 2000. Потоки «дешёвые» только пока они спят: закон Амдала здесь не мешает, потому что потоки не делят общий лок — они независимо ждут внешний ответ. Реальная цена — **память**: каждому потоку ОС выделяет стек, обычно ~1 МБ. 2000 потоков — это ~2 ГБ только на стеки.

Применяем к нашему кейсу: входящий поток 100 rps × латентность 0.5 с = **50 одновременно выполняющихся платежей**. Приложение не знает rate теста, но знает лимит аккаунта: `rateLimitPerSec × averageProcessingTime = 120 × 0.5 = 60` — чуть больше необходимых 50, то есть формула по лимиту аккаунта даёт размер с небольшим запасом. Это и есть наш размер пула.

### 2.3 Пулы потоков и ThreadPoolExecutor

Создавать новый поток на каждый запрос — дорого (создание потока — тяжёлая операция) и опасно (ничто не ограничивает их максимум). **Пул потоков** переиспользует фиксированное число потоков и держит очередь задач.

Главный класс в Java — `ThreadPoolExecutor` с шестью параметрами конструктора:

| Параметр | Смысл | Наш выбор |
|---|---|---|
| `corePoolSize` | потоков держится даже без задач | 60 |
| `maximumPoolSize` | максимум потоков | 60 (fixed pool) |
| `keepAliveTime` | сколько живут лишние потоки без работы | 0 (неактуально при fixed) |
| `workQueue` | очередь задач; **должна быть ограниченной** — это защита от бесконечной памяти | `LinkedBlockingQueue(60)` |
| `threadFactory` | контроль создания потоков (имена, daemon, размер стека) | `NamedThreadFactory` со стеком 256 КБ |
| `rejectionHandler` | что делать задаче, когда и потоки заняты, и очередь полна | `CallerBlockingRejectedExecutionHandler` |

### 2.4 Переполнение очереди и rejection-политики

Когда очередь заполнена и все потоки заняты, новая задача **отвергается** — за это отвечает `RejectedExecutionHandler`:
- `AbortPolicy` (по умолчанию) — бросает `RejectedExecutionException`;
- `DiscardPolicy` — молча выбрасывает новую задачу (теряем платежи!);
- `DiscardOldestPolicy` — выбрасывает самую старую задачу в очереди;
- **свой handler** — можно реализовать любую политику.

У нас остался (из hw-07) кастомный `CallerBlockingRejectedExecutionHandler`: он **блокирует вызвавший поток**, пока в очереди не появится место (до 30 мин). Смысл: платежи **не теряются никогда**, а давление растёт «вверх по стеку» — блокируется Jetty-поток, принимающий HTTP-запросы, то есть нагрузка сама создаёт backpressure на тест-раннер. Для платёжной системы это правильная политика: потерять платёж хуже, чем задержать.

### 2.5 «Проглоченные» исключения

`pool.submit { ... }` внутри оборачивает лямбду в `FutureTask`: он ловит любое исключение задачи и **сохраняет его внутри Future**. Если результат Future никто не читает (а мы обычно его не читаем — мы просто «отправили и забыли»), исключение **исчезает молча**: ни в логах, ни в консоли. Это классическая ловушка пулов.

Варианты лечения из теории:
1. анализировать каждый возвращённый Future — неудобно, разработчики это не выдерживают;
2. оборачивать каждое тело лямбды в try-catch — дублирование кода;
3. **декоратор-обёртка `ExecutorTask`** — одна обёртка, применяемая во всех местах submit. Наш выбор.

## 3. Путь платежа в приложении

Чтобы понимать, где что работает:

```
bombardier (тест-раннер)
   │  POST /orders/{id}/payment?deadline=20000
   ▼
APIController.payOrder            — принимает запрос, возвращает createdAt
   ▼
OrderPayer.processPayment         — кладёт задачу в ПУЛ (наша правка)
   ▼  (поток пула)
PaymentSystemImpl.submitPaymentRequest — перебирает аккаунты (у нас один: acc-9)
   ▼
PaymentExternalSystemAdapterImpl.performPaymentAsync
   ├─ logSubmission   → event sourcing → Postgres
   ├─ OkHttp call.execute()  ← БЛОКИРУЮЩИЙ вызов, до 4 попыток с backoff
   └─ logProcessing   → event sourcing → Postgres
```

## 4. Что было до правок и почему не работало

1. **Пул 16 потоков + очередь 8000.** Пропускная способность пула = 16 потоков / ~0.7 с на задачу ≈ **23 платежа/с** при входящих 100 rps. Очередь в 8000 мест росла бы на ~77 задач/с и заполнилась за ~100 секунд, дальше — rejection. Платежи ждали бы в очереди десятки секунд и массово пропускали дедлайн 20 с. Причина — пул был «магическим числом», никак не связанным с параметрами аккаунта.
2. **Исключения задач пула молча исчезали** (см. 2.5): если `paymentESService.create` падал, платёж терялся без единой строки в логах.
3. **Мониторинг не работал под наш кейс**: у метрик приложения не было лейбла `service`, поэтому панели Grafana с фильтром `service=~"$service"` были пустыми; панели ретраев и латентности смотрели на аккаунт `acc-7` (hw-07).

## 5. Правки

### 5.1 `PaymentAccountsConfig.kt` — пул, вычисленный из параметров аккаунта

Было: один `@Bean accountAdapters`, пул собирался внутри `OrderPayer` на месте константой 16.

Стало: три бина. Сначала **фактические параметры аккаунтов** вынесены в отдельный бин (HTTP-запрос к провайдеру теперь выполняется один раз и его результат переиспользуют все, кому нужно):

```kotlin
@Bean
fun accountProperties(timeouts: PaymentTimeoutProperties): List<PaymentAccountProperties> {
    val request = HttpRequest.newBuilder()
        .uri(URI("http://${paymentProviderHostPort}/external/accounts?serviceName=$serviceName&token=$token"))
        .GET()
        .build()

    val resp = javaClient.send(request, HttpResponse.BodyHandlers.ofString())

    return mapper.readValue<List<PaymentAccountProperties>>(resp.body(), ...)
        .filter { it.accountName in allowedAccounts }
        .map { it.copy(enabled = true) }
        .onEach(::println)
}
```

Дальше — **сердце правки**: пул, размер которого вычисляется по закону Литтла из реальных параметров аккаунтов (никаких магических констант):

```kotlin
@Bean
fun paymentExecutor(
    accountProperties: List<PaymentAccountProperties>,
    meterRegistry: MeterRegistry
): ExecutorService {
    val poolSize = accountProperties.sumOf {
        ceil(it.rateLimitPerSec * it.averageProcessingTime.toMillis() / 1000.0).toInt()
    }.coerceAtLeast(1)
    println("Payment executor pool size: $poolSize")
    return ExecutorServiceMetrics.monitor(
        meterRegistry,
        ThreadPoolExecutor(
            poolSize,
            poolSize,
            0L,
            TimeUnit.MILLISECONDS,
            LinkedBlockingQueue(poolSize),
            NamedThreadFactory("payment-submission-executor", executorStackSizeBytes),
            CallerBlockingRejectedExecutionHandler()
        ),
        "payment-submission-executor",
    )
}
```

Разбор построчно:

- **`rateLimitPerSec * averageProcessingTime.toMillis() / 1000.0`** — закон Литтла в миллисекундах: максимальный устойчивый поток аккаунта (запросов/с) × время обработки (мс) / 1000 = сколько запросов одновременно будет «в полёте». Для acc-9: 120 × 500 / 1000 = **60 потоков**. Считаем в мс (а не в секундах), чтобы не терять дробную часть: если провайдер выдаст `averageProcessingTime = PT0.4S` и `rateLimitPerSec = 90`, в секундах `90 × 0.4 = 36.0` ок, но при `PT1.2S` и `rateLimitPerSec = 15` секунды дают `15 × 1 = 15` вместо правильных 18. `ceil` округляет вверх — нехватка потоков хуже избытка. Считаем в миллисекундах (а не в секундах), чтобы не терять дробную часть на коротких временах обработки.
- **`sumOf { ... }`** — пул один на все аккаунты, поэтому размеры каждого аккаунта складываются.
- **`coerceAtLeast(1)`** — защита от вырожденного случая (нулевые параметры → нулевой пул, пул без потоков просто не работает).
- **`LinkedBlockingQueue(poolSize)`** — **ограниченная** очередь ёмкостью в размер пула (теория: очередь должна быть ограничена, чтобы приложение не копило бесконечный хвост задач, которые всё равно не успеют в дедлайн). В нормальном режиме очередь пуста; при всплеске она впитывает ~1 секунду нагрузки.
- **`NamedThreadFactory("payment-submission-executor", executorStackSizeBytes)`** — потокам пула даётся узнаваемое имя (видно в логах и thread dump) и **маленький стек 256 КБ** (вместо дефолтного ~1 МБ). При 60 потоках это 15 МБ вместо 60 МБ, а если формула выдаст сотни потоков на другом аккаунте — спасает память.
- **`CallerBlockingRejectedExecutionHandler()`** — см. 2.4: последний рубеж, платежи не теряются.
- **`ExecutorServiceMetrics.monitor(...)`** — оборачивает пул в Micrometer-прокси, который публикует метрики `executor_*` с именем `payment-submission-executor`. Именно эти метрики видны в Grafana (панель «Executors info», оставшаяся с hw-07).

И третий бин — адаптеры, как и раньше, но теперь из общего списка свойств:

```kotlin
@Bean
fun accountAdapters(
    accountProperties: List<PaymentAccountProperties>,
    paymentService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    meterRegistry: MeterRegistry,
    timeouts: PaymentTimeoutProperties
): List<PaymentExternalSystemAdapter> {
    return accountProperties.map {
        PaymentExternalSystemAdapterImpl(it, paymentService, paymentProviderHostPort, token, meterRegistry, timeouts)
    }
}
```

Итог: при старте приложение печатает `Payment executor pool size: 60` — размер пул получает **сам**, из ответа провайдера. Если завтра провайдер сменит параметры acc-9, пул пересчитается без правок кода.

### 5.2 `OrderPayer.kt` — инжект готового пула и обёртка задач

Было:

```kotlin
private val paymentExecutor = ExecutorServiceMetrics.monitor(
    meterRegistry,
    ThreadPoolExecutor(16, 16, 0L, TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(8_000),
        NamedThreadFactory("payment-submission-executor"),
        CallerBlockingRejectedExecutionHandler()),
    "payment-submission-executor",
)
...
paymentExecutor.submit {
    val createdEvent = paymentESService.create { it.create(paymentId, orderId, amount) }
    paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
}
```

Стало:

```kotlin
@Service
class OrderPayer(
    private val paymentExecutor: ExecutorService,
) {
    ...
    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        paymentExecutor.submit(
            ExecutorTask {
                val createdEvent = paymentESService.create { it.create(paymentId, orderId, amount) }
                logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
            }
        )
        return createdAt
    }
}
```

Две перемены:
1. **Пул больше не создаётся внутри `OrderPayer`** — он приходит через конструктор как Spring-бин из `PaymentAccountsConfig`. Размер пула теперь определяется в одном месте и по данным аккаунта, а не константой рядом с бизнес-логикой.
2. Лямбда обёрнута в **`ExecutorTask`** — см. следующий пункт.

### 5.3 `ExecutorTask.kt` — новый класс (лечим «проглоченные» исключения)

```kotlin
class ExecutorTask(private val block: () -> Unit) : Runnable {
    companion object {
        val logger = LoggerFactory.getLogger(ExecutorTask::class.java)
    }

    override fun run() {
        try {
            block()
        } catch (e: Exception) {
            logger.error("Executor task failed unexpectedly", e)
        }
    }
}
```

Это **декоратор над `Runnable`** (вариант 3 из теории): внутри — та же лямбда, но `run()` оборачивает её в try-catch и при падении пишет полный stack trace в логи. Теперь, если упадёт создание платежа в event store или отправка, это перестаёт быть «молчаливым исчезновением» — в логе будет `ERROR Executor task failed unexpectedly` с причиной. Для вызывающего кода ничего не меняется: по-прежнему одна строка `paymentExecutor.submit(ExecutorTask { ... })`.

### 5.4 `NamedThreadFactory.kt` — управление стеком потока

```kotlin
class NamedThreadFactory(
    private val prefix: String,
    private val stackSize: Long = 0L,
) : ThreadFactory {
    private val sequence = AtomicInteger(1)

    override fun newThread(r: Runnable): Thread {
        val seq = sequence.getAndIncrement()
        val thread = Thread(null, r, prefix + (if (seq > 1) "-$seq" else ""), stackSize)
        thread.isDaemon = true
        return thread
    }
}
```

Добавлен второй параметр `stackSize` (default `0` = «размер по умолчанию JVM» — все старые вызовы фабрики работают как раньше, ничего не сломалось). Для пула платежей передаётся `256L * 1024`: используется четырёхаргументный конструктор `Thread(group, runnable, name, stackSize)`, позволяющий задать размер стека. Теория прямо указывает: «каждому потоку ОС выделяет кусочек под стек, часто ~1 МБ — посчитайте, сколько потоков влезет в вашу память». 60 потоков × 256 КБ = 15 МБ вместо 60 МБ; если формула когда-нибудь выдаст 500 потоков, разница будет 125 МБ против 500 МБ.

### 5.5 `application.properties`

```properties
payment.accounts=${PAYMENT_ACCOUNTS:acc-9}
...
management.metrics.tags.service=${PAYMENT_SERVICE_NAME}
```

- **`payment.accounts`** — включён аккаунт кейса acc-9 (по нему фильтруется список, полученный от провайдера).
- **`management.metrics.tags.service`** — добавляет **общий тег** `service=cas-m3404-08` ко **всем** метрикам приложения. Это была скрытая проблема мониторинга: панели дашборда фильтруют метрики по `service=~"$service"`, а у наших метрик такого лейбла не было — панели были бы пустыми даже при работающем приложении. Значение берётся из переменной окружения, значение совпадает с тем же тегом у метрик bombardier — фильтры дашборда начинают матчить обе стороны.

### 5.6 `ServicesStatistic.json` и `prometheus.yml`

- В Grafana-дашборде панели «Payments (acc-7)» (ретраи и перцентили латентности внешних вызовов) переведены на **acc-9** — 5 мест в JSON.
- В `prometheus.yml` добавлен job `on-prem-job` → `77.234.215.138:8081`: если при on-prem прогоне сервер опубликует actuator приложения, локальный prometheus подхватит метрики удалённого прогона автоматически (пока целевой порт закрыт — таргет просто в статусе down).

## 6. Метрики: что важно и что они показывают

Дашборд: `http://localhost:3000` (admin/quipy), папка *bombardier* → **Services statistic**. Источник — Prometheus (скрейпит приложение на `:8081/actuator/prometheus` и bombardier на `:1234` каждые 10 с).

### Метрики пула (панель «Executors info») — от `ExecutorServiceMetrics.monitor`

| Метрика | Что показывает | Как читать в нашем тесте |
|---|---|---|
| `executor_active_threads{name="payment-submission-executor"}` | сколько потоков прямо в работе | в покое 0; под нагрузкой ~60 — пул занят целиком |
| `executor_queued_tasks` | длина очереди задач | **самая важная**: должна держаться около 0; устойчивый рост = пул не успевает → платежи ждут → дедлайны горят |
| `executor_pool_size_threads` | фактический размер пула | 60 — подтверждение формулы |
| `executor_completed_tasks_total` | всего выполнено задач | к концу теста должно быть ровно 5000 — ни одна не потерялась |
| `executor_seconds_sum / _count` | суммарное и среднее время выполнения задачи | у нас ~0.69 с: 0.5 с вызов + бэкоффы ретраев |

### Метрики внешних вызовов (панель «Payments (acc-9)») — из адаптера

| Метрика | Что показывает |
|---|---|
| `payment_external_call_seconds{quantile="0.5|0.8|0.99"}` | перцентили латентности вызова внешней системы. p50 ≈ 0.44 c (примерно `averageProcessingTime`), p99 ≈ 1 c — это вызовы, упёршиеся в наш таймаут 1 c и прерванные |
| `payment_external_retries_total{reason}` | ретраи по причинам: `business_fail` (внешняя система сама «фейлит» транзакцию — в этом тесте ~22% попыток), `timeout`, `http_429`, `http_5xx`. Рост `http_429` = превысили rate-лимит; рост `timeout` = внешняя система не успевает |

### Метрики bombardier (панели «Tests info», «Payments outcome rate») — видно исход всего теста

| Метрика | Что показывает |
|---|---|
| `payment_finished_total{outcome="SUCCESS/FAIL"}` | исходы платежей на стороне тест-раннера — **главная метрика зачёта** |
| `test_duration_count{testOutcome}` | сколько тестов завершилось успешно/провально |
| `stage_duration_ok_*` | длительность стадий (авторизация, создание заказа, оплата) — где именно затык |

### Здоровье самого приложения (панели JVM / Jetty / HTTP)

`jvm_memory_used_bytes`, `jvm_threads_live_threads` (наша вилка: ~200+ потоков), `system_cpu_usage`, `jetty_threads_busy`, `http_server_requests_seconds` — латентность приёма запросов. Если executor-метрики в порядке, а `http_server_requests` плохие — проблема на входе, а не в пуле.

## 7. Эксперименты: четыре прогона и что они доказали

Мы прогнали локальный тест (100 rps / 5000 / 20 c) несколько раз с разными конфигурациями пула — это дало больше понимания, чем любая теория:

| Прогон | Пул | Таймаут вызова | Успешно | Пропуски дедлайна |
|---|---|---|---|---|
| 1 | **60** (Литтл) | 1 с (дефолт) | **4984 = 99.68%** | 16 |
| 2 | 156 | 10 с | 3179 = 63.6% | 1821 |
| 3 | 108 | 1 с | 4019 = 80.4% | 981 |
| 4 | **60** (Литтл, повтор прогона 1) | 1 с | **4974 = 99.48%** | 26 |

**Прогон 1** — формула Литтла как есть. 99.68%. Все 16 пропусков имели длительность ровно ~22 с = дедлайн 20 с + ~2 с ожидания в нашей очереди: транзиентные задержки на пиках.

**Прогон 2** — попытка «улучшить»: больше потоков (156) и терпеливый таймаут (10 с). **Провал в 1.5 раза хуже.** Разбор: с 10-секундным таймаутом потоки перестали прерывать зависшие вызовы и стали **держать до 156 одновременных соединений** к внешней системе, у которой всего 50 слотов. Внешняя система (это тоже JVM с Jetty на ~200 потоков) задохнулась: половина её пула висела в ожидании слотов, счётчик ретраев `business_fail` вырос до 9902, а серверных обработок — всего 3179. Классический **congestive collapse**: перегрузили не себя — перегрузили напарника.

**Прогон 3** — промежуточные 108 потоков: 80.4%, деградация началась уже здесь.

**Прогон 4** — возврат к формуле: 99.48%, конфигурация воспроизводима (разница 16 ↔ 26 пропусков — случайность инъекций business_fail, они составляют ~22% попыток).

**Главный вывод:** закон Литтла задаёт правильный порядок размера пула, но не менее важно **не превысить пропускную способность внешней системы**. Наша конкурентность не должна быть сильно выше её `parallelRequests`: лишние потоки не добавляют пропускной способности (слоты всё равно 50), но «зажимают» внешнюю систему висящими соединениями и обрушивают её. 60 потоков при 50 слотах — золотая середина: покрытие слотов с запасом на потоки, спящие в backoff.

Оставшиеся 0.3–0.5% пропусков — **структурный предел аккаунта**: 50 слотов × 2 tps = 100 tps против 100 rps входящих + 22% инъекций бизнес-фейлов. Аккаунт работает на пределе, редкие «хвостовые» платежи неизбежно не успевают. Это свойство кейса, а не дефект решения.

## 8. Выводы

1. Размер пула блокирующих вызовов — не константа, а расчёт: `threads = throughput × latency` (закон Литтла). Мы вычисляем его из фактических параметров аккаунта, которые провайдер отдаёт при старте, — смена аккаунта автоматически пересчитывает пул.
2. Очередь пула обязана быть ограниченной, а rejection-политика — осознанной: у нас кастомный блокирующий handler, гарантирующий, что платежи не теряются.
3. Исключения в задачах пула молча проглатываются Future'ом — решается один раз написанным декоратором `ExecutorTask`.
4. Память под потоки управляема: `ThreadFactory` с уменьшенным стеком.
5. Больше потоков ≠ быстрее: при узком месте во внешней системе превышение её конкурентной ёмкости обрушивает обоих (прогоны 2–3 против 1 и 4).
6. Метрики пула (`executor_queued_tasks`, `executor_active_threads`) — прямой индикатор здоровья: очередь растёт → пула не хватает; активность в потолке при пустой очереди → узкое место снаружи.
