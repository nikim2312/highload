# Высоконагруженный Go‑сервис с аналитикой (rolling average и z‑score) в Kubernetes

Автор: Мишин Никита
Дата: 15.12.2025

---

## Назначение проекта

Целью проекта является создание и демонстрация высоконагруженного сервиса на Go, который принимает потоковые метрики и выполняет базовую онлайн‑аналитику. В рамках работы сервис разворачивается в Kubernetes и масштабируется автоматически под нагрузкой.

Ключевые задачи:

* реализовать HTTP‑сервис на Go для обработки входящих метрик;
* добавить аналитику нагрузки: скользящее среднее (rolling average) и поиск аномалий по z‑score;
* развернуть решение в Kubernetes (Minikube / Kind / Killercoda, при желании — облако);
* подключить мониторинг (Prometheus + Grafana) и HPA;
* зафиксировать результаты тестирования и метрики.

---

## Возможности сервиса

### HTTP API

Сервис предоставляет следующие эндпоинты:

* `POST /ingest` — приём метрик в формате JSON `{timestamp, cpu, rps}`;
* `GET /analyze` — текущее состояние аналитики (окно, средние значения, σ, доля аномалий);
* `GET /metrics` — метрики в формате Prometheus;
* `GET /healthz` — проверка живости;
* `GET /readyz` — проверка готовности к приёму трафика.

### Аналитика

* Скользящее среднее по RPS с окном из 50 событий.
* Детекция аномалий по z‑score (порог 2σ, окно 50).

### Хранение состояния

* Redis используется для хранения последних вычисленных значений аналитики.

### Параллельная обработка

* Буферизированный канал размером 10 000 событий.
* Пул воркеров на горутинах.
* Количество воркеров настраивается через переменную окружения `WORKERS`.

### Метрики Prometheus

Экспортируются следующие метрики:

* `http_requests_total`
* `http_request_latency_seconds`
* `ingest_events_total`
* `anomalies_total`
* `rolling_average_rps`
* `anomaly_rate`

---

## Общая архитектура

```
Клиент (Locust / ab)
        ↓
     Ingress
        ↓
     Service
        ↓
   Pods (Go‑service)
        ↓
      Redis
```

* Prometheus автоматически собирает метрики с подов.
* Grafana используется для визуализации.
* HPA масштабирует Deployment по загрузке CPU.

---

## Зависимости и требования

### Программное обеспечение

* Go версии 1.22 и выше
* Docker
* kubectl
* Minikube или Kind
* Helm
* Locust или Apache Bench для генерации нагрузки

### Ресурсы для локального запуска

Рекомендуемая конфигурация Minikube:

```bash
minikube start --cpus=2 --memory=4g
```

### Облачная среда (по желанию)

* Yandex.Cloud Managed Kubernetes
* VK Cloud
* Минимум 2 ноды (t3.small)

---

## Быстрый запуск без Kubernetes

```bash
go mod tidy
go build -o go-service main.go
./go-service
```

Отправка тестовой метрики:

```bash
curl -s -X POST http://localhost:8080/ingest \
  -H 'Content-Type: application/json' \
  -d '{"timestamp":0,"cpu":55,"rps":1000}'
```

Получение аналитики:

```bash
curl -s http://localhost:8080/analyze | jq
```

Метрики:

```bash
curl -s http://localhost:8080/metrics | head
```

### Переменные окружения

* `LISTEN_ADDR=:8080`
* `WINDOW_SIZE=50`
* `ANOMALY_THRESHOLD=2.0`
* `WORKERS=4`
* `REDIS_ADDR=localhost:6379`
* `PPROF=0|1`

---

## Сборка Docker‑образа

```bash
docker build -t go-service:latest .
docker run --rm -p 8080:8080 \
  -e REDIS_ADDR=host.docker.internal:6379 \
  go-service:latest
```

Образ собирается мультистейдж‑сборкой и использует distroless, что позволяет уменьшить итоговый размер (менее 300 MB).

---

## Развёртывание в Minikube

### 1. Запуск кластера

```bash
minikube start --cpus=2 --memory=4g
```

### 2. Сборка образа внутри Minikube

```bash
eval $(minikube docker-env)
docker build -t go-service:latest .
```

### 3. Установка Redis

```bash
helm repo add bitnami https://charts.bitnami.com/bitnami
helm install redis bitnami/redis --set auth.enabled=false
```

Redis будет доступен по адресу `redis-master:6379`.

### 4. Применение манифестов

```bash
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
kubectl apply -f k8s/hpa.yaml
```

### 5. Ingress

```bash
minikube addons enable ingress
kubectl apply -f k8s/ingress.yaml
```

Добавление записи в `/etc/hosts`:

```bash
echo "$(minikube ip) go-service.local" | sudo tee -a /etc/hosts
```

Проверка:

```bash
kubectl get pods -o wide
kubectl get hpa go-service-hpa
curl -s http://go-service.local/analyze | jq
```

---

## Альтернатива: Kind

```bash
kind create cluster --name go-k8s
docker build -t go-service:latest .
kind load docker-image go-service:latest --name go-k8s
kubectl apply -f k8s/
```

Для работы Ingress потребуется установка ingress‑nginx вручную.

---

## Запуск в Killercoda

1. Откройте Kubernetes‑лабораторию Killercoda.
2. Склонируйте репозиторий или загрузите файлы проекта.
3. Примените манифесты:

```bash
kubectl apply -f k8s/
kubectl port-forward svc/go-service 8080:80
```

Нагрузочные тесты выполняются через `localhost:8080`.

---

## Мониторинг и визуализация

### Prometheus и Grafana

Вариант с отдельной установкой:

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install prom prometheus-community/prometheus

helm repo add grafana https://grafana.github.io/helm-charts
helm install graf grafana/grafana --set adminPassword=admin

kubectl port-forward svc/grafana 3000:80
```

Grafana будет доступна по адресу `http://localhost:3000` (admin/admin).

Альтернатива — установка `kube-prometheus-stack`:

```bash
helm install monitor prometheus-community/kube-prometheus-stack
```

Поды сервиса имеют аннотации для автоматического scrape метрик.

### Рекомендуемые дашборды

* RPS по эндпоинтам
* P95 / P99 latency
* Rolling average RPS
* Количество и частота аномалий

---

## Автомасштабирование (HPA)

Настройки:

* Target CPU utilization: 70%
* Минимум реплик: 2
* Максимум реплик: 5

Наблюдение за масштабированием:

```bash
kubectl get hpa go-service-hpa -w
kubectl top pods
```

Под нагрузкой 500–1000 RPS ожидается рост числа подов до 3–4 при задержке менее 50 мс.

---

## Нагрузочное тестирование

### Locust

```bash
pip install locust

locust -f locust/locustfile.py \
  -u 1000 -r 200 --run-time 5m \
  --host http://go-service.local
```

Через port‑forward:

```bash
kubectl port-forward svc/go-service 8080:80
locust -f locust/locustfile.py \
  -u 1000 -r 200 --run-time 5m \
  --host http://localhost:8080
```

### Apache Bench

```bash
cat > payload.json <<'EOF'
{"timestamp":0,"cpu":55,"rps":1000}
EOF

ab -n 60000 -c 200 \
  -T 'application/json' \
  -p payload.json \
  http://go-service.local/ingest
```

---

## Подтверждение результатов

Для отчёта рекомендуется сохранить:

* состояние кластера (`kubectl get pods`, `kubectl get hpa`);
* загрузку подов (`kubectl top pods`);
* графики Prometheus и Grafana;
* результаты Locust / ab;
* логи сервиса (запуск, обработка, graceful shutdown).

---

## Профилирование (pprof)

Включается через переменную `PPROF=1`.

```bash
kubectl port-forward deploy/go-service 6060:6060
go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30
```

---

## Redis: рекомендации

* Для разработки используется Redis без аутентификации.
* В production:

    * включить пароль и ACL;
    * задать TTL и eviction‑политику;
    * использовать Secrets и отдельный Service.

---

## Оптимизация и тюнинг

* Увеличение размера буфера каналов.
* Подбор количества воркеров (`WORKERS`).
* Корректные CPU / memory requests и limits.
* Настройка размера аналитического окна.
* Профилирование CPU и памяти.

---

## Типовые проблемы

* HPA не работает — проверьте наличие `metrics-server` и CPU requests.
* Ingress недоступен — убедитесь, что аддон включён и hosts настроен.
* Prometheus не видит метрики — проверьте аннотации и путь `/metrics`.

---

## Безопасность и лицензии

* Используются open source библиотеки (`prometheus/client_golang`, `go-redis`).
* Для production рекомендуется:

    * закрыть доступ к `/metrics` и pprof;
    * использовать TLS в Ingress;
    * применять NetworkPolicy.

---

## Возможные улучшения

* Подключение Kafka для реальных стримов.
* Использование ServiceMonitor.
* Добавление алертов через Alertmanager.
* Эксперименты с простыми временными моделями (ARIMA / ETS).
