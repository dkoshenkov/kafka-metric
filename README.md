# kafka-metric

Сервер опрашивает Kafka-брокеры в Kubernetes каждые 2 секунды и отдаёт их TCP-соединения на `/metrics` в формате Prometheus. Для поиска утечки можно сравнить рост `ESTABLISHED`, накопление `CLOSE_WAIT` и баланс появившихся и исчезнувших соединений.

## Конфигурация и запуск

В [deploy/config/kafka-metric.yaml](deploy/config/kafka-metric.yaml) укажи namespace, label selector брокеров и локальные порты из Kafka `listeners`. Для локального запуска нужен Go 1.26 или новее. Выбери `kube.context` в YAML или оставь текущий контекст kubeconfig.

```bash
go run .
curl -fsS http://localhost:9090/metrics
```

Сервер читает `deploy/config/kafka-metric.yaml` при старте из корня проекта. `KAFKA_METRIC_CONFIG` задаёт путь к другому файлу.

| Поле | Назначение |
| --- | --- |
| `kafka.namespace`, `kafka.selector`, `kafka.ports` | Обязательные поля. `kafka.ports` перечисляет порты, на которых брокеры слушают внутри pod. |
| `kafka.interval` | Целевой интервал опроса `2s` по умолчанию. Циклы выполняются последовательно. |
| `kafka.container` | Контейнер с `sh` и `cat`. По умолчанию берётся контейнер из аннотации `kubectl.kubernetes.io/default-container` или первый в pod. |
| `kafka.include_unknown_ip` | При `true` подставляет IP в `source`, если pod определить не удалось. По умолчанию такие соединения идут в `source="unknown"`. Каждый адрес создаёт отдельный ряд в Prometheus. |
| `kube.client_namespaces` | Дополнительные namespace для сопоставления IP с клиентским pod. Namespace брокеров включён автоматически. |
| `kube.kubeconfig`, `kube.context` | Путь к kubeconfig и контекст для локального запуска. В Kubernetes сервер использует ServiceAccount. |
| `kube.timeout` | Таймаут операции Kubernetes. По умолчанию `5s`. |
| `server.listen` | Адрес HTTP-сервера. По умолчанию `:9090`. Для доступа с локальной машины можно указать `127.0.0.1:9090`. |

## Kubernetes

Собери образ из [deploy/Dockerfile](deploy/Dockerfile) для архитектур своих нод и загрузи его в доступный кластеру registry.

```bash
docker buildx build -f deploy/Dockerfile --platform linux/amd64,linux/arm64 \
  -t registry.example.com/monitoring/kafka-metric:0.1.0 --push .
```

Укажи этот образ в [deploy/deploy.yaml](deploy/deploy.yaml), заполни `deploy/config/kafka-metric.yaml` и примени манифесты в namespace брокеров.

```bash
kubectl -n kafka apply -k deploy
kubectl -n kafka port-forward svc/kafka-metric 9090:9090
```

Kustomize монтирует конфиг из ConfigMap. При изменении YAML новый ConfigMap запускает обновление Deployment. Role выдаёт `get/list` для `pods` и `get/create` для `pods/exec` в namespace брокеров. Для каждого дополнительного namespace из `kube.client_namespaces` выдай тому же ServiceAccount `list` на `pods` через RoleBinding в соответствующем namespace. `pods/exec` разрешает выполнять команды в pod, а `kafka.selector` задаёт область опроса приложения.

Пример настройки Prometheus для namespace `kafka`.

```yaml
scrape_configs:
  - job_name: kafka-tcp
    scrape_interval: 2s
    scrape_timeout: 1s
    static_configs:
      - targets: ["kafka-metric.kafka.svc:9090"]
```

## Поиск утечки

График активных соединений по брокеру и источнику.

```promql
sum by (namespace, broker, source) (kafka_tcp_connections{state="ESTABLISHED"})
```

Сокеты в `CLOSE_WAIT` показывают, где удалённая сторона начала закрытие, а локальная ещё держит сокет.

```promql
sum by (namespace, broker) (kafka_tcp_connections{state="CLOSE_WAIT"})
```

Баланс наблюдаемых входов в `ESTABLISHED` и выходов из него за 15 минут.

```promql
sum by (namespace, broker) (increase(kafka_tcp_established_appeared_total[15m]))
- sum by (namespace, broker) (increase(kafka_tcp_established_disappeared_total[15m]))
```

Устойчивый рост `ESTABLISHED` или `CLOSE_WAIT` при сопоставимой нагрузке помогает выделить брокер и клиентский pod для проверки. `kafka_tcp_established_delta` показывает разницу между двумя подряд успешными снимками. Соединения, которые успели открыться и закрыться между опросами, остаются за пределами счётчиков.

При ошибке получения снимка `kafka_tcp_broker_collection_success` равен `0`, а текущие TCP-метрики брокера отсутствуют. `kafka_tcp_discovery_success` показывает доступность списка брокеров, `kafka_tcp_brokers_discovered` показывает число совпадений селектора. Проверяй полноту сбора перед сравнением итогов.

Перед сравнением трафика по `source` проверь `kafka_tcp_client_pod_list_success{namespace="apps"}` для нужного namespace. Значение `1` означает, что список pod получен, даже если он пуст. При `0` часть соединений может перейти в `source="unknown"` или в ряды по IP. Если получить список брокеров не удалось, опрос клиентских namespace пропускается и эта метрика отсутствует.

Сбор рассчитан на Linux-брокеры с little-endian архитектурой, включая `amd64` и `arm64`. Pod с `hostNetwork` использует общую сетевую таблицу ноды и помечается ошибкой сбора. При NAT или проксировании брокер видит адрес посредника.
