from pydantic import BaseSettings, Field


class Settings(BaseSettings):
    kafka_bootstrap: str = Field("localhost:9092", env="KAFKA_BOOTSTRAP")
    kafka_topic: str = Field("doc-events", env="KAFKA_TOPIC")
    kafka_dlq_topic: str = Field("doc-events-dlq", env="KAFKA_DLQ_TOPIC")
    kafka_group_id: str = Field("doc-processor", env="KAFKA_GROUP_ID")
    kafka_topic_partitions: int = Field(3, env="KAFKA_TOPIC_PARTITIONS")
    postgres_dsn: str = Field(
        "postgresql://docs:docs@localhost:5432/docs", env="POSTGRES_DSN"
    )
    log_level: str = Field("INFO", env="LOG_LEVEL")
    metrics_port: int = Field(8000, env="METRICS_PORT")
    max_db_attempts: int = Field(5, env="MAX_DB_ATTEMPTS")

    class Config:
        case_sensitive = False
