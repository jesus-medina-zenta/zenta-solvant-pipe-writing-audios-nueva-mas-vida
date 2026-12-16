"""Retencion de carpetas del SFTP: decision pura y borrado contra un cliente SFTP falso."""
import stat

from src.services.sftp_service import SFTPService
from src.utils.seleccion import carpetas_a_eliminar, fecha_de_carpeta


def test_fecha_de_carpeta_acepta_ambos_formatos():
    assert fecha_de_carpeta("20261216").day == 16
    assert fecha_de_carpeta("16122026").month == 12


def test_fecha_de_carpeta_ignora_lo_que_no_es_fecha():
    for nombre in ("Audios", "2026121", "99999999", "20261301", "backup_old"):
        assert fecha_de_carpeta(nombre) is None


def test_deja_las_mas_recientes():
    nombres = [f"202612{d:02d}" for d in range(1, 13)]
    assert sorted(carpetas_a_eliminar(nombres, 10)) == ["20261201", "20261202"]


def test_no_elimina_si_hay_menos_del_maximo():
    assert carpetas_a_eliminar(["20261201", "20261216"], 10) == []


def test_mezcla_de_formatos_ordena_por_fecha_real():
    assert carpetas_a_eliminar(["20261201", "16122026"], 1) == ["20261201"]


def test_nunca_toca_nombres_que_no_son_fecha():
    assert carpetas_a_eliminar(["Audios", "tmp", "20261201", "20261202"], 1) == ["20261201"]


def test_nunca_elimina_las_protegidas():
    assert carpetas_a_eliminar(["20261201", "20261202"], 1, protegidas=("20261201",)) == []


class _Attr:
    def __init__(self, nombre, es_dir):
        self.filename = nombre
        self.st_mode = (stat.S_IFDIR if es_dir else stat.S_IFREG) | 0o755


class _SftpFalso:
    def __init__(self, arbol):
        self.arbol = arbol          # ruta -> lista de (nombre, es_dir)
        self.borrados = []

    def listdir_attr(self, ruta):
        return [_Attr(n, d) for n, d in self.arbol[ruta]]

    def remove(self, ruta):
        self.borrados.append(("archivo", ruta))

    def rmdir(self, ruta):
        self.borrados.append(("carpeta", ruta))


def _arbol():
    return {
        "/up": [("20261201", True), ("20261202", True), ("20261203", True), ("notas.txt", False)],
        "/up/20261201": [("a.wav", False), ("b.wav", False)],
    }


def test_dry_run_no_borra_nada():
    sftp = _SftpFalso(_arbol())
    sobrantes = SFTPService._retencion(sftp, "/up", 2, aplicar=False)
    assert sobrantes == ["20261201"] and sftp.borrados == []


def test_aplicar_borra_contenido_y_carpeta_solo_de_las_sobrantes():
    sftp = _SftpFalso(_arbol())
    SFTPService._retencion(sftp, "/up", 2, aplicar=True)
    assert sftp.borrados == [
        ("archivo", "/up/20261201/a.wav"),
        ("archivo", "/up/20261201/b.wav"),
        ("carpeta", "/up/20261201"),
    ]
