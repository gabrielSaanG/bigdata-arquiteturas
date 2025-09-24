# 🏗️ Benchmarking Big Data Architectures

Este projeto implementa e compara diferentes **arquiteturas de processamento de dados** utilizando o dataset **Titanic**. O objetivo é avaliar **tempo de execução**, **latência** e **throughput** em cenários batch, stream, lambda e kappa.

---

## 📌 Arquiteturas Implementadas
- **Batch** → Processamento em lote do arquivo `titanic.csv`.
- **Stream** → Processamento em tempo real via Kafka.
- **Lambda** → Combinação de batch (arquivo) e streaming (Kafka).
- **Kappa** → Processamento unificado somente em streaming.

---

## ⚙️ Tecnologias Utilizadas
- [Apache Spark (PySpark)](https://spark.apache.org/)  
- [Apache Kafka](https://kafka.apache.org/)  
- [Docker](https://www.docker.com/) (para rodar o Kafka)  
- Python 3.10+  
- Pandas  

---

## 🚀 Como Executar

1. **Subir o Kafka via Docker**
   ```bash
   docker-compose up -d
2. **Rodar o producer para enviar os dados do Titanic ao tópico events**
   ```bash
   python kafka_producer.py
3. **Executar o Benchmark**
   ```bash
   python benchmark.py
4. Os resultados (tempo, throughput e latência) serão salvos em benchmark_results.csv
