"""
Configuración de la aplicación usando Pydantic para validación.
"""
from typing import Optional
from pydantic_settings import BaseSettings
from pydantic import Field


class DatabaseConfig(BaseSettings):
    """Configuración para bases de datos PostgreSQL."""

    host: str = Field(default="localhost", description="Host de PostgreSQL")
    port: int = Field(default=5432, description="Puerto de PostgreSQL")
    database: str = Field(default="postgres", description="Nombre de la base de datos")
    user: str = Field(default="postgres", description="Usuario de PostgreSQL")
    password: str = Field(default="", description="Contraseña de PostgreSQL")

    model_config = {
        "env_prefix": "POSTGRES_",
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "extra": "ignore"
    }

    @property
    def connection_string(self) -> str:
        """Retorna la cadena de conexión para PostgreSQL."""
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"



class AppConfig(BaseSettings):
    """Configuración principal de la aplicación."""

    # Configuración general
    app_name: str = Field(default="zenta-template-pipe-python", description="Nombre de la aplicación")
    log_level: str = Field(default="INFO", description="Nivel de logging")
    environment: str = Field(default="dev", description="Entorno de ejecución")

    # Configuración de procesamiento
    batch_size: int = Field(default=1000, description="Tamaño del lote para procesamiento")
    max_retries: int = Field(default=3, description="Número máximo de reintentos")
    retry_delay: int = Field(default=5, description="Delay entre reintentos en segundos")

    #configuración de agente
    agent_id: str = Field(default="agent_8501k59e3x6qe3rbw4vzt66rtae0", description="ID(s) de agente separados por coma")

    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "extra": "ignore"  # Ignora variables de entorno adicionales
    }

class SFTPConfig(BaseSettings):
    host: str
    port: int
    username: str
    password: str
    upload_path: str
    # Huella SHA256 de la host key del servidor (formato ssh-keygen: SHA256:xxxx).
    host_key_fingerprint: str = ""
    # Retencion: maximo de carpetas de dia dentro de upload_path (las mas antiguas se eliminan)
    retention_folders: int = 10
    # False = solo registra lo que eliminaria (dry-run). True = elimina de verdad.
    retention_apply: bool = False

    model_config = {
        "env_prefix": "SFTP_",
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "extra": "ignore"
    }

class FirestoreConfig(BaseSettings):
    project_id: str
    registros_llamadas_collection: str
    database: str
    audios_status_collection: str

    model_config = {
        "env_prefix": "FIRESTORE_",
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "extra": "ignore"
    }

class CloudStorageConfig(BaseSettings):
    """Configuración para Google Cloud Storage."""
    
    project_id: str = Field(default="", description="ID del proyecto de Google Cloud")
    bucket_name: str = Field(default="", description="Nombre del bucket")
    audio_prefix: str = Field(default="audio/", description="Prefijo para archivos de audio")
    
    model_config = {
        "env_prefix": "GCS_",
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "extra": "ignore"
    }

class PipelineConfig(BaseSettings):
    """Configuración para el pipeline."""
    delete_after_upload: bool = Field(default=True, description="Borrar archivos del bucket después de subir")
    convert_to_wav: bool = Field(default=True, description="Convertir archivos a formato WAV")
    target_date: Optional[str] = Field(default=None, description="Fecha a procesar en formato DDMMYYYY, YYYYMMDD o YYYY-MM-DD")
    target_timezone: str = Field(default="America/Santiago", description="Zona horaria para interpretar target_date")
    excluded_outcomes: str = Field(default="NC,BV", description="Resultados de llamada cuyo audio no se sube (separados por coma)")
    batch_size: int = Field(default=20, description="Audios que se marcan PROCESSING y se procesan por tanda")
    concurrency: int = Field(default=4, description="Audios procesados en paralelo dentro de una tanda")
    max_audios: int = Field(default=0, description="Tope de audios por corrida; 0 = todos los pendientes del dia")
    max_run_seconds: int = Field(default=0, description="No inicia tandas nuevas pasado este tiempo; 0 = sin limite")
    
    model_config = {
        "env_prefix": "PIPE_",
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "extra": "ignore"
    }

def get_pipeline_config() -> PipelineConfig:
    """Obtiene la configuración del pipeline."""
    return PipelineConfig()

def get_sftp_config() -> SFTPConfig:
    return SFTPConfig()

def get_cloud_storage_config() -> CloudStorageConfig:
    """Obtiene la configuración de Cloud Storage."""
    return CloudStorageConfig()

def get_config() -> AppConfig:
    """
    Obtiene la configuración de la aplicación.
    Útil para testing y para evitar errores en importación.
    """
    return AppConfig()

def get_firestore_config() -> FirestoreConfig:
    return FirestoreConfig()

def get_database_config() -> DatabaseConfig:
    """
    Obtiene la configuración de la base de datos.
    """
    return DatabaseConfig()


# Instancia global de configuración (solo se crea cuando se necesita)
config: Optional[AppConfig] = None


def init_config() -> AppConfig:
    """
    Inicializa la configuración global.
    """
    global config
    if config is None:
        config = AppConfig()
    return config
