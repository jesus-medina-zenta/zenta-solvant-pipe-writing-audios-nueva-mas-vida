"""
Pipeline para transferir archivos de audio desde Google Cloud Storage a SFTP con conversión.
"""
import asyncio
import tempfile
import os
import shutil
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from typing import List, Dict, Any, Optional
from datetime import date, datetime, timezone
from pathlib import Path

from src.models.data_models import ProcessingStats
from src.models.firestore_records import AudioProcessingTask, AudioStatus, AudioStatusRecord
from src.services.audio_service import AudioAnalyzerService
from src.services.filename_service import FilenameService
from src.utils.seleccion import carpeta_del_dia, codigos_excluidos, excluir_por_resultado, fecha_objetivo, indice_por_conversacion, limitar
from src.services.firestore_service import FirestoreService

from src.config import get_cloud_storage_config, get_firestore_config, get_pipeline_config, get_sftp_config
from src.utils.audio_runtime import get_ffmpeg_path
from src.utils.logger import get_logger
from src.services.gcs_service import CloudStorageService
from src.services.sftp_service import SFTPService

logger = get_logger(__name__)

EXTENSIONES_AUDIO = [".mp3", ".wav", ".m4a"]


class Pipeline:
    """
    Pipeline para transferir y convertir archivos de audio desde GCS a SFTP.
    """

    def __init__(self, audio_filter: Optional[Dict[str, Any]] = None, convert_to_wav: Optional[bool] = None, delete_after_upload: Optional[bool] = None):
        """
        Inicializa el pipeline.

        Args:
            audio_filter: Filtros para archivos de audio
            convert_to_wav: Si True, convierte todos los archivos a WAV
            delete_after_upload: Si True, borra archivos del bucket después de subir exitosamente
        """
        # Configuraciones
        self.gcs_config = get_cloud_storage_config()
        self.sftp_config = get_sftp_config()
        self.pipeline_config = get_pipeline_config()

        # Servicios
        self.gcs_service = CloudStorageService(
            project_id=self.gcs_config.project_id,
            bucket_name=self.gcs_config.bucket_name,
        )
        self.sftp_service = SFTPService(self.sftp_config)
        self.firestore_service = FirestoreService()
        self.audio_service = AudioAnalyzerService()

        # Configuración de procesamiento
        self.batch_size = max(1, self.pipeline_config.batch_size)
        self.concurrency = max(1, self.pipeline_config.concurrency)
        self.max_audios = self.pipeline_config.max_audios
        self.max_run_seconds = self.pipeline_config.max_run_seconds
        self.enable_status_updates = getattr(self.pipeline_config, 'enable_status_updates', True)
        self.convert_to_wav = convert_to_wav if convert_to_wav is not None else getattr(self.pipeline_config, 'convert_to_wav', True)
        self.delete_after_upload = delete_after_upload if delete_after_upload is not None else getattr(self.pipeline_config, 'delete_after_upload', True)
        self.target_date = self._resolve_target_date()

        # Filtros para archivos de audio
        self.audio_filter = audio_filter or {
            "prefix": self.gcs_config.audio_prefix,
            "extensions": [".mp3"]
        }

        # Se llenan una vez por corrida: listar el bucket por cada audio tardaba ~10 s cada vez.
        self._indice_bucket: Dict[str, Dict[str, Any]] = {}
        self._registros_llamada: Dict[str, Any] = {}
        # Audios que ElevenLabs dejo vacios (~44 bytes): no hay nada que subir y no cuentan como falla.
        self._danados: set = set()

        # Directorio temporal y estadísticas
        self.temp_dir = tempfile.mkdtemp(prefix="audio_pipeline_")
        self.stats = ProcessingStats()

    async def run(self) -> bool:
        """
        Ejecuta el pipeline completo basado en estados de Firestore.

        Returns:
            bool: True si fue exitoso
        """
        logger.info("Iniciando Audio Pipeline - Status-Driven")
        logger.info(f"GCS Bucket: {self.gcs_config.bucket_name}")
        logger.info(f"SFTP Host: {self.sftp_config.host}")
        logger.info(f"Tamaño de lote: {self.batch_size}, audios en paralelo: {self.concurrency}")
        logger.info(f"Conversión a WAV: {'Activada' if self.convert_to_wav else 'Desactivada'}")

        inicio = time.monotonic()
        try:
            self.stats.start_time = datetime.now(timezone.utc)
            self.firestore_service.connect()

            # Paso 1: Obtener audios pendientes desde Firestore
            pending_audios = await asyncio.to_thread(
                self.firestore_service._query_pending_audios_sync,
                limit=None,
                target_date=self.target_date,
                target_timezone=self.pipeline_config.target_timezone,
            )
            total_pendientes = len(pending_audios)
            self._registros_llamada = await asyncio.to_thread(self._leer_registros_llamada, pending_audios)
            pending_audios = self._excluir_por_resultado(pending_audios)
            if total_pendientes != len(pending_audios):
                logger.info(f"Audios omitidos por resultado de llamada: {total_pendientes - len(pending_audios)}")
            pending_audios = limitar(pending_audios, self.max_audios)

            if not pending_audios:
                logger.info("No hay audios pendientes para procesar")
                await self._aplicar_retencion_sftp()
                return True

            self.stats.total_files = len(pending_audios)
            logger.info(f"Encontrados {len(pending_audios)} audios pendientes")

            archivos = await self.gcs_service.extract({
                "prefix": self.gcs_config.audio_prefix,
                "extensions": EXTENSIONES_AUDIO,
            })
            if not archivos:
                # Sin listado no se puede distinguir "no existe" de "fallo GCS": no se marca nada.
                logger.error("No se pudo listar el bucket de audios: no se procesa nada en esta corrida")
                return False
            self._indice_bucket = indice_por_conversacion(archivos, FilenameService.extract_conversation_id_from_filename)
            logger.info(f"Índice del bucket: {len(self._indice_bucket)} conversaciones")

            # Paso 2: Procesar en lotes
            successfully_processed = []
            failed_tasks = []
            sin_procesar = 0

            for i in range(0, len(pending_audios), self.batch_size):
                if self.max_run_seconds and time.monotonic() - inicio > self.max_run_seconds:
                    sin_procesar = len(pending_audios) - i
                    logger.warning(
                        f"Se alcanzó el tiempo máximo de la corrida ({self.max_run_seconds} s): "
                        f"{sin_procesar} audios quedan para la próxima"
                    )
                    break

                batch = pending_audios[i:i + self.batch_size]
                logger.info(f"Procesando lote {i//self.batch_size + 1}: {len(batch)} audios")

                batch_results = await self._process_audio_batch(batch)

                for task in batch_results:
                    if task.processing_status == "completed":
                        successfully_processed.append(task)
                    else:
                        failed_tasks.append(task)

            # Paso 3: Log estadísticas finales
            self.stats.finish()
            self._log_final_statistics(successfully_processed, failed_tasks)

            # Determinar éxito general
            fallas_reales = [t for t in failed_tasks if t.conversation_id not in self._danados]
            if self._danados:
                logger.info(f"Audios vacíos o dañados marcados FAILED (no cuentan como falla): {len(self._danados)}")
            procesados = len(successfully_processed) + len(fallas_reales)
            success_rate = len(successfully_processed) / procesados if procesados else 1
            pipeline_success = success_rate >= 0.8 and not sin_procesar  # Al menos 80% de éxito y nada pendiente

            if pipeline_success:
                logger.info("Pipeline completado exitosamente")
            else:
                logger.warning(f"Pipeline completado con advertencias - {success_rate:.1%} de éxito, {sin_procesar} sin procesar")

            await self._aplicar_retencion_sftp()
            return pipeline_success

        except Exception as e:
            logger.exception(f"Error crítico en pipeline: {e}")
            return False
        finally:
            await self._cleanup()
            if not self.stats.end_time:
                self.stats.finish()

    async def _aplicar_retencion_sftp(self) -> None:
        """Deja como maximo N carpetas de dia en el SFTP. Nunca hace fallar el job."""
        try:
            if getattr(self.pipeline_config, "target_date", None):
                logger.info("Retencion SFTP omitida: corrida manual con PIPE_TARGET_DATE")
                return
            carpeta_hoy = self._get_remote_upload_dir()
            base, _, nombre_hoy = carpeta_hoy.rpartition("/")
            await asyncio.to_thread(
                self.sftp_service.aplicar_retencion,
                base,
                self.sftp_config.retention_folders,
                self.sftp_config.retention_apply,
                (nombre_hoy,),
            )
        except Exception as e:
            logger.warning(f"No se pudo aplicar la retencion del SFTP: {e}")

    def _get_remote_upload_dir(self) -> str:
        return carpeta_del_dia(self.sftp_config.upload_path, self.target_date)

    def _resolve_target_date(self) -> Optional[date]:
        return fecha_objetivo(
            getattr(self.pipeline_config, "target_date", None),
            self.sftp_config.upload_path,
            self.pipeline_config.target_timezone,
        )

    def _leer_registros_llamada(self, pending_audios: list) -> Dict[str, Any]:
        """Registro de llamada de cada audio pendiente, consultados en paralelo."""
        ids = list({audio.id_conversacion for audio in pending_audios})
        with ThreadPoolExecutor(max_workers=8) as pool:
            registros = pool.map(self.firestore_service._get_call_record_sync, ids)
            return dict(zip(ids, registros))

    def _excluir_por_resultado(self, pending_audios: list) -> list:
        """Los audios de llamadas sin contacto util (NC, BV) no se suben al cliente."""
        def resultado_de(audio) -> Optional[str]:
            call_record = self._registros_llamada.get(audio.id_conversacion)
            if not call_record:
                return None
            return FilenameService._extract_codigo_finalizacion(call_record)

        return excluir_por_resultado(
            pending_audios,
            resultado_de,
            codigos_excluidos(self.pipeline_config.excluded_outcomes),
        )

    async def _process_audio_batch(self, audio_records: List[AudioStatusRecord]) -> List[AudioProcessingTask]:
        """
        Procesa un lote de audios de forma concurrente.
        """
        # Crear tareas de procesamiento
        tasks = []
        for record in audio_records:
            task = AudioProcessingTask(
                conversation_id=record.id_conversacion,
                audio_status=record,
                document_id=getattr(record, 'document_id', None)
            )
            tasks.append(task)

        logger.info(f"Creadas {len(tasks)} tareas de procesamiento")

        # Marcar como "en procesamiento"
        if self.enable_status_updates:
            await self._mark_batch_as_processing(tasks)

        semaphore = asyncio.Semaphore(self.concurrency)

        async def process_with_semaphore(task):
            async with semaphore:
                return await self._process_single_audio_task(task)

        # Ejecutar todas las tareas
        results = await asyncio.gather(
            *[process_with_semaphore(task) for task in tasks],
            return_exceptions=True
        )

        # Manejar resultados y excepciones
        processed_tasks = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                tasks[i].processing_status = "failed"
                tasks[i].error_message = str(result)
                logger.error(f"Error procesando {tasks[i].conversation_id}: {result}")
                processed_tasks.append(tasks[i])
            else:
                processed_tasks.append(result)

        return processed_tasks

    async def _set_status(self, task: AudioProcessingTask, status: AudioStatus) -> bool:
        if not self.enable_status_updates:
            return True
        return await asyncio.to_thread(
            self.firestore_service._update_audio_status_sync,
            task.conversation_id,
            status,
            getattr(task.audio_status, 'document_id', None),
        )

    async def _fallar(self, task: AudioProcessingTask, mensaje: str, status: AudioStatus) -> AudioProcessingTask:
        """
        Deja la tarea fallida. Con AUDIO_SAVED_IN_BUCKET el audio se reintenta en la próxima
        corrida (fallas transitorias); con FAILED o NOT_FOUND no se vuelve a intentar.
        """
        task.processing_status = "failed"
        task.error_message = mensaje
        self.stats.add_failed()
        logger.warning(f"{task.conversation_id}: {mensaje} -> {status.value}")
        await self._set_status(task, status)
        return task

    async def _process_single_audio_task(self, task: AudioProcessingTask) -> AudioProcessingTask:
        """
        Procesa una sola tarea de audio de principio a fin.
        """
        local_path = None
        try:
            logger.info(f"Procesando audio: {task.conversation_id}")

            # 1. Buscar archivo específico en bucket
            task.processing_status = "downloading"
            audio_file = self._indice_bucket.get(task.conversation_id)
            if not audio_file:
                return await self._fallar(task, "Archivo no encontrado en bucket", AudioStatus.NOT_FOUND)

            # 2. Descargar archivo
            blob_name = audio_file.get("name")
            local_filename = blob_name.replace("/", "_")
            local_path = os.path.join(self.temp_dir, "original", local_filename)
            os.makedirs(os.path.dirname(local_path), exist_ok=True)

            download_success = await self.gcs_service.download_file(blob_name, local_path)
            if not download_success:
                return await self._fallar(task, f"Error descargando {blob_name}", AudioStatus.AUDIO_SAVED_IN_BUCKET)

            task.local_path = local_path
            task.original_filename = blob_name
            self.stats.add_downloaded()

            original_format = Path(blob_name).suffix.lower().replace(".", "")
            audio_metadata = await asyncio.to_thread(self.audio_service.get_audio_metadata, local_path, original_format)
            audio_duration_seconds = audio_metadata.get("duration_seconds")
            logger.info(
                f"Audio {task.conversation_id}: duración {audio_metadata.get('duration_formatted', 'N/A')}, "
                f"{audio_metadata.get('file_size_bytes', 0)} bytes, formato {audio_metadata.get('format', 'unknown')}"
            )

            if audio_duration_seconds is not None:
                duration_updated = await asyncio.to_thread(
                    self.firestore_service.update_call_duration_audio, task.conversation_id, audio_duration_seconds
                )
                if not duration_updated:
                    logger.warning(f"Error actualizando duración para {task.conversation_id}")

            # 3. Obtener datos del usuario y construir nombre personalizado
            call_record = self._registros_llamada.get(task.conversation_id)
            if call_record is None:
                call_record = await asyncio.to_thread(self.firestore_service._get_call_record_sync, task.conversation_id)
            if call_record:
                task.user_variables = call_record
                task.target_filename = FilenameService.build_filename_from_call_record(call_record)
                logger.info(f"Nombre construido para {task.conversation_id}: {task.target_filename}")
            else:
                # Nombre de respaldo
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                task.target_filename = f"PP_error_{timestamp}_{task.conversation_id}_unknown.wav"
                logger.warning(f"Usando nombre de respaldo para {task.conversation_id}: {task.target_filename}")

            # 4. Convertir a WAV (si es necesario)
            if self.convert_to_wav:
                task.processing_status = "converting"
                original_extension = Path(blob_name).suffix.lower()

                if original_extension != ".wav":
                    converted_filename = Path(task.target_filename).stem + ".wav"
                    converted_path = os.path.join(self.temp_dir, "converted", f"{task.conversation_id}_{converted_filename}")
                    os.makedirs(os.path.dirname(converted_path), exist_ok=True)

                    conversion_success = await self._convert_to_wav(local_path, converted_path, original_extension)
                    if not conversion_success:
                        # Archivo dañado (p. ej. los de 44 bytes): reintentarlo no sirve.
                        if audio_duration_seconds is None:
                            self._danados.add(task.conversation_id)
                        return await self._fallar(task, f"Error convirtiendo {blob_name}", AudioStatus.FAILED)
                    task.converted_path = converted_path
                    self.stats.add_converted()
                else:
                    task.converted_path = local_path
                    self.stats.add_converted()

            # 5. Subir a SFTP
            task.processing_status = "uploading"
            remote_upload_dir = self._get_remote_upload_dir()
            upload_data = [{
                "local_path": task.converted_path or task.local_path,
                "remote_path": f"{remote_upload_dir}/{task.target_filename}",
                "target_filename": task.target_filename
            }]

            upload_success = await self.sftp_service.load(upload_data)
            if not upload_success:
                return await self._fallar(task, f"Error subiendo a SFTP: {task.target_filename}", AudioStatus.AUDIO_SAVED_IN_BUCKET)

            self.stats.add_uploaded()

            # 6. Actualizar estado en Firestore
            if self.enable_status_updates:
                if await self._set_status(task, AudioStatus.UPLOADED_TO_SFTP):
                    self.stats.add_status_updated()
                else:
                    logger.warning(f"Error actualizando estado para {task.conversation_id}")

            task.processing_status = "completed"
            logger.info(f"Audio procesado exitosamente: {task.conversation_id} -> {task.target_filename}")

            return task

        except Exception as e:
            logger.error(f"Error procesando {task.conversation_id}: {e}")
            try:
                return await self._fallar(task, str(e), AudioStatus.FAILED)
            except Exception as update_error:
                logger.error(f"Error actualizando estado FAILED para {task.conversation_id}: {update_error}")
                return task
        finally:
            # /tmp de Cloud Run vive en memoria: sin borrar, cientos de WAV agotan la RAM del job.
            for ruta in {local_path, task.converted_path}:
                if ruta and os.path.exists(ruta):
                    try:
                        os.remove(ruta)
                    except OSError:
                        pass

    async def _mark_batch_as_processing(self, tasks: List[AudioProcessingTask]) -> None:
        """
        Marca un lote de tareas como 'PROCESSING' para evitar procesamiento concurrente.
        """
        try:
            resultados = await asyncio.gather(*[self._set_status(task, AudioStatus.PROCESSING) for task in tasks])
            for task, success in zip(tasks, resultados):
                if not success:
                    logger.warning(f"Error marcando como PROCESSING: {task.conversation_id}")

            logger.info(f"Marcadas {len(tasks)} tareas como PROCESSING")

        except Exception as e:
            logger.error(f"Error marcando lote como PROCESSING: {e}")

    async def _convert_to_wav(self, input_path: str, output_path: str, original_extension: str) -> bool:
        """
        Convierte un archivo de audio a WAV usando ffmpeg.
        """
        try:
            def _convert():
                ffmpeg_path = get_ffmpeg_path()
                if not ffmpeg_path:
                    raise FileNotFoundError("No se encontro ffmpeg para convertir audio")

                command = [
                    ffmpeg_path,
                    "-y",
                    "-i",
                    input_path,
                    "-ar",
                    "44100",
                    "-ac",
                    "2",
                    "-sample_fmt",
                    "s16",
                    output_path,
                ]
                subprocess.run(command, check=True, capture_output=True, text=True)

                # Verificar que el archivo se creó correctamente
                if not os.path.exists(output_path) or os.path.getsize(output_path) == 0:
                    raise Exception("Archivo WAV no se creó correctamente")

                return True

            return await asyncio.to_thread(_convert)

        except Exception as e:
            logger.error(f"Error en conversión de audio: {e}")
            return False

    def _log_final_statistics(self, successful_tasks: List[AudioProcessingTask], failed_tasks: List[AudioProcessingTask]) -> None:
        """
        Registra estadísticas finales del procesamiento.
        """
        total_tasks = len(successful_tasks) + len(failed_tasks)
        success_rate = (len(successful_tasks) / total_tasks * 100) if total_tasks > 0 else 0

        logger.info("===== ESTADISTICAS FINALES DEL PIPELINE =====")
        logger.info(f"Total audios encontrados: {self.stats.total_files}")
        logger.info(f"Audios procesados: {total_tasks}")
        logger.info(f"Exitosos: {len(successful_tasks)}")
        logger.info(f"Fallos: {len(failed_tasks)}")
        logger.info(f"Tasa de exito: {success_rate:.1f}%")
        logger.info(f"Archivos descargados: {self.stats.downloaded_files}")
        logger.info(f"Archivos convertidos: {self.stats.converted_files}")
        logger.info(f"Archivos subidos: {self.stats.uploaded_files}")
        logger.info(f"Estados actualizados: {self.stats.updated_status_files}")
        logger.info(f"Carpeta SFTP destino: {self._get_remote_upload_dir()}")
        logger.info(f"Tiempo total: {self.stats.processing_time_seconds:.2f}s")
        logger.info("==============================================")

        # Log errores específicos
        if failed_tasks:
            logger.error("ERRORES DETALLADOS:")
            for task in failed_tasks:
                conversation_id = getattr(task, "conversation_id", "unknown")
                error_message = getattr(task, "error_message", "Sin detalle")
                logger.error(f"   {conversation_id}: {error_message}")

    async def _cleanup(self) -> None:
        """Limpia archivos temporales y cierra conexiones."""
        try:
            await self.gcs_service.disconnect()
            await self.sftp_service.disconnect()
        except Exception as e:
            logger.warning(f"Error cerrando conexiones: {e}")

        try:
            if os.path.exists(self.temp_dir):
                await asyncio.sleep(0.5)  # Dar tiempo para liberar archivos
                shutil.rmtree(self.temp_dir)
                logger.info(f"Limpieza completada: {self.temp_dir}")
        except Exception as e:
            logger.warning(f"Error en limpieza: {e}")
