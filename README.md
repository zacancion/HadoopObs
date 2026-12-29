# HadoopObs — Hadoop (YARN & HDFS) Observability Stack

> **English summary:** Containerized observability stack for Apache Hadoop / Cloudera clusters built with **custom Python/Flask Prometheus exporters**, **Prometheus**, **Grafana**, and **Docker Compose**. Polls YARN ResourceManager REST APIs and HDFS NameNode JMX endpoints to expose **46 operational metrics** (cluster health, capacity, DataNode status, and per-application resource consumption with dynamic `zone / db_name / table_name` label extraction).

---

## Arquitectura / Architecture

![HadoopObs Architecture](images/Hadoop-Obs.drawio.png)

El stack se compone de **4 servicios containerizados** en una red aislada (`monitoring`):

| Servicio | Puerto | Tecnología | Rol |
| --- | :---: | --- | --- |
| **`yarn-exporter`** | `9115` | Python, Flask, `prometheus_client` | Consume `/ws/v1/cluster/metrics` y `/ws/v1/cluster/apps/?states=running` del ResourceManager |
| **`hdfs-exporter`** | `9116` | Python, Flask, `prometheus_client` | Consume `/jmx` (`FSNamesystemState`) del NameNode |
| **`prometheus`** | `9090` | `prom/prometheus` | Scrapeo periódico y almacenamiento time-series |
| **`grafana`** | `3000` | `grafana/grafana` | Visualización con datasources y dashboards pre-provisionados |

---

## Métricas Expuestas / Exported Metrics

- **YARN Cluster (`/metrics` — 25 métricas):** aplicaciones (`submitted`, `completed`, `pending`, `running`, `failed`, `killed`), memoria (`totalMB`, `allocatedMB`, `availableMB`, `reservedMB`), vCores (`total`, `allocated`, `available`, `reserved`), contenedores (`allocated`, `reserved`, `pending`) y estado de nodos (`total`, `active`, `lost`, `unhealthy`, `decommissioning`, `decommissioned`, `rebooted`, `shutdown`).
- **YARN Running Applications (`/metrics_yarn_apps` — 12 métricas):** memoria/vCores asignados, `memory_seconds`, `vcore_seconds`, `elapsed_time`, `running_containers`, `cluster_usage_percentage`, recursos reservados/preempted y memoria pendiente por aplicación y agregada del clúster, etiquetadas dinámicamente con `app_id`, `app_type`, `split_app_name`, `zone`, `db_name` y `table_name`.
- **HDFS NameNode (`/metrics` — 9 métricas):** `CapacityTotal`, `CapacityUsed`, `CapacityRemaining`, `BlocksTotal`, `FilesTotal`, `NumLiveDataNodes`, `NumDeadDataNodes`, `NumDecomLiveDataNodes` y `NumDecomDeadDataNodes`.

---

## Inicio Rápido / Quick Start

### 1. Requisitos
- Docker y Docker Compose
- Conectividad HTTP hacia las APIs del ResourceManager (YARN) y NameNode (HDFS)

### 2. Definir variables de entorno
```bash
export YARN_API_URL=http://<resourcemanager-host>:8088
export HDFS_API_URL=http://<namenode-host>:9870
```

### 3. Levantar el stack
```bash
docker compose up -d --build
```

- **Grafana:** `http://localhost:3000` *(credenciales demo por defecto: `admin` / `admin` — cambiar `GF_SECURITY_ADMIN_PASSWORD` antes de usar en ambientes compartidos)*
- **Prometheus:** `http://localhost:9090`

---

## Capturas / Dashboards

### Prometheus Targets & States
![Prometheus States](images/PROMETHUES-States.png)

### Grafana — HDFS
![HDFS Dashboard](images/HDFS-Dashboard.png)

### Grafana — YARN
![YARN Dashboard 1](images/YARN-Dashboard-1.png)
![YARN Dashboard 2](images/YARN-Dashboard-2.png)
![YARN Dashboard 3](images/YARN-Dashboard-3.png)

---

## Licencia y Contacto

Distribuido bajo licencia MIT ([LICENSE.md](LICENSE.md)).

- **Autor:** Zacarías Daniel Apaza — Senior Data Platform Engineer | Big Data & Cloud Architect
- **LinkedIn:** https://www.linkedin.com/in/zacariasapaza/
- **Email:** zacancion@gmail.com
