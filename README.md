# 🚀 Robotics Data Pipeline with Airflow, Spark, and Kafka
A modern data engineering pipeline for robotics telemetry data using **Apache Airflow** for orchestration, **Apache Spark** for data processing, and **Apache Kafka** for real-time streaming.

## 🏗️ Architecture Overview
### Medallion Architecture
This pipeline implements the **Medallion Architecture** for data quality and governance:
- **🥉 Bronze Layer**: Raw telemetry data ingestion from robotics sensors
- **🥈 Silver Layer**: Data cleaning, validation, and transformation
- **🥇 Gold Layer**: Business analytics and fleet performance metrics

### Technology Stack
- **Orchestration**: Apache Airflow 2.8.1
- **Data Processing**: Apache Spark 3.5.0 with Delta Lake
- **Streaming**: Apache Kafka with Zookeeper
- **Database**: PostgreSQL 13 for Airflow metadata
- **Development**: Jupyter Notebook for interactive analysis
- **Monitoring**: Kafka UI for message queue visualization

## 🚀 Getting Started
### Prerequisites
- Docker and Docker Compose installed
- Minimum 8GB RAM recommended
- Ports 8080, 8888, 8091, 9090, 9092 available

### Quick Start
```bash
# Clone the repository
git clone https://github.com/yourusername/robotics-data-pipeline.git
cd robotics-data-pipeline
# Start the complete stack
docker compose up -d
# Wait for services to initialize (about 1-2 minutes)
sleep 120
# Access Airflow at http://localhost:8080
# Username: admin
# Password: admin
```

## 📊 Services and Access Points
| Service | URL | Port | Credentials |
|---------|-----|------|-------------|
| Airflow | http://localhost:8080 | 8080 | admin/admin |
| Jupyter | http://localhost:8888 | 8888 | No password |
| Spark UI | http://localhost:9090 | 9090 | - |
| Kafka UI | http://localhost:8091 | 8091 | - |
| PostgreSQL | localhost:5432 | 5432 | airflow/airflow |

## 📁 Project Structure
```
robotics-data-pipeline/
├── dags/                   # Airflow DAGs
│   └── Orchesrtator_dag.py # Main ETL pipeline
├── jobs/                   # Spark jobs
│   ├── bronze_job.py       # Bronze layer processing
│   ├── silver_job.py       # Silver layer processing
│   └── gold_job.py         # Gold layer processing
├── datalake/               # Data storage
│   ├── bronze/             # Raw telemetry data
│   ├── silver/             # Cleaned data
│   └── gold/               # Business-ready data
├── logs/                   # Airflow logs
├── plugins/                # Airflow plugins
├── docker-compose.yml      # Docker configuration
├── sensors_data_mock.py    # Robotics data simulator
└── .env                    # Environment variables
```

## 🛠️ Development Workflow
### 1. Start Services
```bash
docker compose up -d
```

### 2. Generate Test Data
```bash
python sensors_data_mock.py
```

### 3. Access Airflow UI
- Open http://localhost:8080 in your browser
- Login with admin/admin credentials
- Trigger the `robotics_medallion_factory` pipeline

### 4. Monitor Execution
- **Airflow**: Track DAG runs and task status
- **Spark UI**: Check Spark job execution at http://localhost:9090
- **Kafka UI**: Monitor message queues at http://localhost:8091

### 5. Develop with Jupyter
- Access Jupyter Notebook at http://localhost:8888
- Your jobs are mounted at `/home/jovyan/work/jobs/`
- Test Spark code interactively before deploying to Airflow

## 🔧 Configuration
### Airflow Configuration
- **Executor**: LocalExecutor (suitable for development)
- **Database**: PostgreSQL with persistent volume
- **Parallelism**: 32 parallel tasks
- **Webserver**: 1 worker

### Spark Configuration
- **Master**: spark://spark_master:7077
- **Worker**: 2 cores, 1GB memory
- **Delta Lake**: Enabled for ACID transactions
- **Kafka Integration**: Spark SQL Kafka connector

## 🧪 Testing Your Pipeline
### Run Spark Jobs Independently
```bash
# Test bronze layer
docker exec spark_master spark-submit --master spark://spark_master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.1.0 /opt/bitnami/spark/jobs/bronze_job.py
# Test silver layer
docker exec spark_master spark-submit --master spark://spark_master:7077 --packages io.delta:delta-spark_2.12:3.1.0 /opt/bitnami/spark/jobs/silver_job.py
# Test gold layer
docker exec spark_master spark-submit --master spark://spark_master:7077 --packages io.delta:delta-spark_2.12:3.1.0 /opt/bitnami/spark/jobs/gold_job.py
```

### Generate Test Data
```bash
python sensors_data_mock.py
```

## 🚦 Troubleshooting
### Common Issues & Solutions
1. **Port conflicts**: Stop other services using ports 8080, 8888, 8091, 9090, 9092
2. **Memory issues**: Increase Docker memory allocation to at least 8GB
3. **DAG not showing**: Wait 1-2 minutes for Airflow to sync
4. **Connection errors**: Check Docker network configuration

### Check Service Status
```bash
# Check running containers
docker compose ps
# View logs for a specific service
docker compose logs airflow-webserver
docker compose logs spark-master
```

## 📈 Data Flow
1. **Data Ingestion**: Robotics sensors generate telemetry → Kafka topics
2. **Bronze Processing**: Raw data → Delta Lake (bronze layer)
3. **Silver Processing**: Data cleaning → Delta Lake (silver layer)
4. **Gold Processing**: Business logic → Delta Lake (gold layer)
5. **Analytics**: Jupyter notebooks analyze gold layer data

## 🎯 Key Features
- ✅ **Medallion Architecture**: Bronze → Silver → Gold
- ✅ **Real-time Processing**: Kafka streaming integration
- ✅ **Delta Lake**: ACID transactions and schema evolution
- ✅ **Monitoring**: Full visibility with Airflow, Spark, and Kafka UIs
- ✅ **Development Ready**: Jupyter integration for interactive development
- ✅ **Scalable**: Easy to add more Spark workers

## 🚀 Deployment
### Development Mode
```bash
docker compose up -d
```

### Production Mode
```bash
# Use the original docker-compose.yml for production
docker compose up -d
```

## 📚 Learning Resources
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Delta Lake Documentation](https://delta.io/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)

---

## 🚀 Future Work
This stage of the project currently works with **simulated data** (sensor mock data). The next steps include:

1. **Integration with ROS bags**: Incorporate real-world data from ROS bags to validate and improve the system's performance.
2. **Self-driving car data**: Extend the pipeline to handle data from autonomous vehicles, ensuring compatibility with real-time sensor inputs and processing requirements.
3. **Enhancements**:
   - Improve data preprocessing for real-world scenarios.
   - Optimize the pipeline for scalability and efficiency.
   - Add support for additional sensor types and data formats.

---

**Built with ❤️ for robotics data engineering**