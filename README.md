# Real-Time Urban Traffic Analytics Pipeline

Este proyecto es un pipeline de datos distribuido y de extremo a extremo (End-to-End) diseñado para simular, procesar y visualizar métricas de tráfico urbano en tiempo real. Utiliza una arquitectura basada en microservicios contenerizados para garantizar la escalabilidad y la alta disponibilidad.

## Arquitectura del Sistema

El flujo de datos se compone de los siguientes elementos orquestados en Docker:

1. **Producer (Python):** Simula eventos de sensores de tráfico (velocidad y volumen de vehículos) y los transmite continuamente.
2. **Apache Kafka & Zookeeper:** Actúa como el broker de mensajería de alta disponibilidad, ingiriendo el flujo de datos distribuidos en tiempo real.
3. **Consumer (Python - ETL):** Escucha el tópico de Kafka, aplica lógica de reintento para la tolerancia a fallos, extrae de forma segura las variables y realiza la carga (Load) en la base de datos.
4. **InfluxDB 2.7:** Base de datos de series de tiempo (TSDB) optimizada para almacenar métricas con estampados de tiempo de alta precisión.
5. **Dashboard (Dash / Plotly):** Interfaz web reactiva que consulta InfluxDB mediante Flux Queries estructuradas (`pivot`) y actualiza las gráficas automáticamente cada 4 segundos.

---

## Tecnologías Utilizadas

* **Lenguaje:** Python 3.11
* **Streaming & Mensajería:** Apache Kafka, Zookeeper
* **Almacenamiento:** InfluxDB (Time Series Database)
* **Visualización:** Plotly Dash, Pandas
* **Infraestructura:** Docker, Docker Compose

---

##  Cómo Ejecutar el Proyecto Localmente

### Requisitos Previos
* Docker y Docker Compose instalados.
* WSL2 (si estás trabajando en Windows).

### Pasos para el Despliegue

1. **Clonar el repositorio:**
   ```bash
   git clone [https://github.com/TU_USUARIO/urban-traffic.git](https://github.com/TU_USUARIO/urban-traffic.git)
   cd urban-traffic

## Evidencia del Sistema en Funcionamiento
![Dashboard de Tráfico en Tiempo Real](docs/dashboard.png)
