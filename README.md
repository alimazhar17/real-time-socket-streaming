# Real-Time Socket Streaming with Apache Spark

A real-time data streaming pipeline that processes Yelp review data through socket connections, performs AI-powered sentiment analysis using OpenAI's GPT-4, and streams the enriched data to Apache Kafka using Apache Spark Structured Streaming.

## 🎯 Project Overview

This project demonstrates a complete end-to-end real-time data processing pipeline that:

- **Streams data** from JSON files through TCP sockets in micro-batches
- **Processes streams** using Apache Spark Structured Streaming
- **Enriches data** with AI-powered sentiment analysis via OpenAI GPT-4
- **Publishes results** to Apache Kafka topics for downstream consumption
- **Scales horizontally** with Spark's distributed computing on a containerized cluster

## 🏗️ Architecture

![System Architecture](src/assets/System_architecture.png)

The pipeline consists of three main components:

### 1. Data Producer (`streaming-socket.py`)
A TCP socket server that simulates real-time data streaming by reading Yelp review data from JSON files and transmitting records in configurable chunks. Features include:
- Resumable streaming with position tracking
- Configurable batch sizes and transmission rates
- Handles client connections and disconnections gracefully
- Timestamps conversion for JSON serialization

### 2. Stream Processor (`spark-streaming.py`)
A Spark Structured Streaming application that:
- Consumes data from TCP socket streams
- Parses JSON records into structured DataFrames
- Applies AI-powered sentiment analysis using GPT-4
- Transforms data for Kafka ingestion
- Writes enriched records to Kafka topics with exactly-once semantics

### 3. Distributed Spark Cluster (Docker)
A containerized Apache Spark cluster with:
- One master node for cluster coordination
- One worker node for distributed computation (scalable to multiple workers)
- Shared volumes for jobs, datasets, and configuration
- Custom Docker image with Python dependencies pre-installed

## 🔄 Data Flow

```
Yelp Review JSON → Socket Server → Spark Streaming → Sentiment Analysis (GPT-4) → Kafka Topic
```

1. **Ingestion**: Reviews are read from `yelp_academic_dataset_review.json` and streamed via socket
2. **Streaming**: Spark connects to the socket and continuously reads incoming data
3. **Schema Parsing**: JSON strings are parsed into structured records with fields:
   - `review_id`: Unique identifier for the review
   - `user_id`: User who wrote the review
   - `business_id`: Business being reviewed
   - `stars`: Rating (1-5 stars)
   - `date`: Review timestamp
   - `text`: Review content
4. **Enrichment**: Each review text is analyzed for sentiment (POSITIVE/NEGATIVE/NEUTRAL) using GPT-4
5. **Publishing**: Enriched records are serialized and published to Kafka topic `customers_review`

## 🧠 AI-Powered Sentiment Analysis

The project leverages OpenAI's GPT-4 model to classify customer reviews in real-time. The sentiment analysis:
- Uses a custom system prompt for consistent classification
- Returns one of three sentiments: POSITIVE, NEGATIVE, or NEUTRAL
- Handles null/empty text gracefully
- Operates as a User Defined Function (UDF) in Spark for distributed processing

## 🛠️ Technology Stack

- **Apache Spark 3.5**: Distributed stream processing engine
- **Apache Kafka**: Message broker for event streaming
- **OpenAI GPT-4**: Large language model for sentiment analysis
- **Docker & Docker Compose**: Containerization and orchestration
- **Python 3.x**: Primary programming language
- **PySpark**: Python API for Spark
- **Pandas**: Data manipulation for socket streaming

## 📊 Use Cases

This architecture pattern is ideal for:
- **Real-time customer feedback analysis**: Process reviews as they arrive
- **Social media monitoring**: Analyze sentiment of posts and comments in real-time
- **Customer support**: Classify and route support tickets based on sentiment
- **Market research**: Track brand perception through streaming social data
- **Content moderation**: Flag negative content in real-time

## 🔐 Security & Configuration

The project uses a centralized configuration system (`config/config.py`) for:
- OpenAI API credentials
- Kafka cluster connection details (SASL/SSL authentication)
- Schema Registry endpoints
- Environment-specific settings

## 📈 Scalability

The architecture supports horizontal scaling:
- **Socket servers** can run multiple instances on different ports
- **Spark workers** can be added to the cluster (uncomment additional workers in `docker-compose.yml`)
- **Kafka partitions** enable parallel consumption by downstream services
- **Checkpointing** ensures fault tolerance and exactly-once processing

## 🔍 Key Features

- **Micro-batch processing**: Configurable chunk sizes for optimal throughput
- **Fault tolerance**: Automatic reconnection and error recovery
- **State management**: Checkpoint-based recovery for stream processing
- **Monitoring**: Spark UI available on port 9090 for real-time metrics
- **Extensibility**: Modular design allows easy integration of additional transformations

## 📁 Project Structure

```
src/
├── config/
│   └── config.py           # Centralized configuration
├── datasets/
│   └── yelp_academic_dataset_review.json
├── jobs/
│   ├── streaming-socket.py  # Socket server for data streaming
│   └── spark-streaming.py   # Spark streaming application
├── docker-compose.yml       # Spark cluster orchestration
├── Dockerfile.spark         # Custom Spark image
└── requirements.txt         # Python dependencies
```

## 🌟 Highlights

- **Production-ready**: Implements best practices for streaming applications
- **Real-time AI**: Integrates large language models into stream processing
- **Cloud-native**: Containerized architecture ready for Kubernetes deployment
- **Observable**: Built-in monitoring through Spark UI and structured logging
- **Reproducible**: Fully dockerized for consistent environments

## 🔮 Future Enhancements

Potential extensions to this project:
- Add Kafka consumers for visualization dashboards
- Implement Apache Airflow for pipeline orchestration
- Add schema evolution support via Schema Registry
- Include data quality checks and validation
- Add metrics export to Prometheus/Grafana
- Implement A/B testing for different sentiment models

---

Built with ❤️ for learning real-time data engineering patterns


