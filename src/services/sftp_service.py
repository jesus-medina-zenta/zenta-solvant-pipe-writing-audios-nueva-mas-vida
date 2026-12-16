import asyncio
import base64
import hashlib
import queue
import stat
from typing import List, Dict, Any
import paramiko
from src.utils.logger import get_logger
from src.utils.seleccion import carpetas_a_eliminar

logger = get_logger(__name__)

class _FingerprintPolicy(paramiko.MissingHostKeyPolicy):
    """Acepta solo la host key cuya huella SHA256 coincide con la configurada."""

    def __init__(self, expected: str):
        self.expected = expected.strip()

    def missing_host_key(self, client, hostname, key):
        digest = base64.b64encode(hashlib.sha256(key.asbytes()).digest()).decode().rstrip("=")
        if f"SHA256:{digest}" != self.expected:
            raise paramiko.SSHException(f"Host key inesperada para {hostname}")


class SFTPService:
    """
    Subida de archivos al SFTP. Cada subida corre en un hilo y usa una conexion propia,
    tomada de un pool: asi varias subidas avanzan en paralelo sin abrir una conexion
    (handshake SSH) por cada archivo.
    """

    def __init__(self, sftp_config):
        self.config = sftp_config
        self._libres: "queue.SimpleQueue" = queue.SimpleQueue()
        self._carpetas_listas: set = set()

    async def load(self, upload_data: List[Dict[str, Any]]) -> bool:
        """Sube archivos al servidor SFTP sin bloquear el event loop."""
        return await asyncio.to_thread(self._upload_files_sync, upload_data)

    def _conectar(self):
        ssh_client = paramiko.SSHClient()
        fingerprint = getattr(self.config, "host_key_fingerprint", "")
        if fingerprint:
            ssh_client.set_missing_host_key_policy(_FingerprintPolicy(fingerprint))
        else:
            logger.warning("SFTP_HOST_KEY_FINGERPRINT no configurada: se acepta cualquier host key (riesgo MITM)")
            ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

        logger.debug(f"Conectando a SFTP: {self.config.host}:{self.config.port}")
        ssh_client.connect(
            hostname=self.config.host,
            port=self.config.port,
            username=self.config.username,
            password=self.config.password,
            timeout=30,
            auth_timeout=30
        )
        try:
            return ssh_client, ssh_client.open_sftp()
        except Exception:
            ssh_client.close()
            raise

    def _tomar(self):
        try:
            return self._libres.get_nowait()
        except queue.Empty:
            return self._conectar()

    @staticmethod
    def _cerrar(conexion) -> None:
        for cliente in reversed(conexion):
            try:
                cliente.close()
            except Exception:
                pass

    def _upload_files_sync(self, upload_data: List[Dict[str, Any]]) -> bool:
        try:
            conexion = self._tomar()
        except Exception as e:
            logger.error(f"Error en conexion SFTP: {e}")
            return False

        _, sftp_client = conexion
        successful_uploads = 0
        conexion_sana = True
        for i, file_info in enumerate(upload_data):
            filename = file_info.get("target_filename")
            try:
                remote_path = file_info["remote_path"]
                remote_dir = '/'.join(remote_path.split('/')[:-1])
                if remote_dir not in self._carpetas_listas:
                    self._ensure_remote_dir(sftp_client, remote_dir)
                    self._carpetas_listas.add(remote_dir)

                sftp_client.put(file_info["local_path"], remote_path)
                logger.info(f"[{i+1}/{len(upload_data)}] Subido: {filename} -> {remote_path}")
                successful_uploads += 1
            except Exception as upload_error:
                # Tras un error no se sabe si la conexion sigue usable: no vuelve al pool.
                logger.error(f"Error subiendo {filename}: {upload_error}")
                conexion_sana = False

        if conexion_sana:
            self._libres.put(conexion)
        else:
            self._cerrar(conexion)
        return successful_uploads == len(upload_data)

    def aplicar_retencion(self, carpeta_base: str, maximo: int, aplicar: bool, protegidas=()) -> List[str]:
        """Conexion propia: deja como maximo `maximo` carpetas de dia en `carpeta_base`."""
        conexion = self._conectar()
        try:
            return self._retencion(conexion[1], carpeta_base, maximo, aplicar, protegidas)
        finally:
            self._cerrar(conexion)

    @classmethod
    def _retencion(cls, sftp_client, carpeta_base: str, maximo: int, aplicar: bool, protegidas=()) -> List[str]:
        base = carpeta_base.rstrip("/")
        carpetas = [a.filename for a in sftp_client.listdir_attr(base) if stat.S_ISDIR(a.st_mode)]
        sobrantes = carpetas_a_eliminar(carpetas, maximo, protegidas)
        logger.info(
            f"Retencion SFTP {base}: {len(carpetas)} carpetas, maximo {maximo}, "
            f"a eliminar {len(sobrantes)} ({'APLICA' if aplicar else 'DRY-RUN'})"
        )
        for nombre in sobrantes:
            if not aplicar:
                logger.info(f"[DRY-RUN] se eliminaria {base}/{nombre}")
                continue
            cls._eliminar_arbol(sftp_client, f"{base}/{nombre}")
            logger.info(f"Carpeta eliminada por retencion: {base}/{nombre}")
        return sobrantes

    @classmethod
    def _eliminar_arbol(cls, sftp_client, ruta: str) -> None:
        """Borra una carpeta remota y su contenido (los enlaces simbolicos se borran, no se siguen)."""
        for entrada in sftp_client.listdir_attr(ruta):
            hijo = f"{ruta}/{entrada.filename}"
            if stat.S_ISDIR(entrada.st_mode):
                cls._eliminar_arbol(sftp_client, hijo)
            else:
                sftp_client.remove(hijo)
        sftp_client.rmdir(ruta)

    async def disconnect(self) -> None:
        """Cierra las conexiones que quedaron en el pool."""
        while True:
            try:
                self._cerrar(self._libres.get_nowait())
            except queue.Empty:
                break

    @staticmethod
    def _ensure_remote_dir(sftp_client, remote_dir: str) -> None:
        if not remote_dir or remote_dir == "/":
            return

        current = ""
        for part in remote_dir.strip("/").split("/"):
            current = f"{current}/{part}"
            try:
                sftp_client.stat(current)
            except OSError:
                try:
                    sftp_client.mkdir(current)
                except OSError:
                    sftp_client.stat(current)
