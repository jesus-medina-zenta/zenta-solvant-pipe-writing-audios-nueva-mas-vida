"""Que dia se procesa y que audios se suben. Sin acceso a servicios, para poder probarlo."""
from __future__ import annotations

from datetime import date, datetime
from typing import Callable, Dict, Iterable, List, Optional, Set, TypeVar
from zoneinfo import ZoneInfo

FORMATOS_FECHA = ("%d%m%Y", "%Y%m%d", "%Y-%m-%d")
# Tricot pidio (04-11-2026) que la carpeta por dia en el SFTP sea YYYYMMDD
FORMATO_CARPETA_SFTP = "%Y%m%d"

T = TypeVar("T")


def fecha_objetivo(
    configurada: Optional[str],
    ruta_sftp: str,
    zona_horaria: str,
    ahora: Optional[datetime] = None,
) -> date:
    """
    Dia cuyos audios se suben: PIPE_TARGET_DATE si viene, la fecha al final de la ruta
    SFTP si la trae (uso manual antiguo) y, si no, hoy en la zona horaria indicada.
    """
    valor = configurada
    if not valor:
        ultima_parte = ruta_sftp.rstrip("/").split("/")[-1]
        if ultima_parte.isdigit() and len(ultima_parte) == 8:
            valor = ultima_parte

    if not valor:
        return (ahora or datetime.now(ZoneInfo(zona_horaria))).astimezone(ZoneInfo(zona_horaria)).date()

    for formato in FORMATOS_FECHA:
        try:
            return datetime.strptime(valor, formato).date()
        except ValueError:
            continue
    raise ValueError("PIPE_TARGET_DATE debe usar formato DDMMYYYY, YYYYMMDD o YYYY-MM-DD")


def carpeta_del_dia(ruta_sftp: str, fecha: Optional[date]) -> str:
    """
    Carpeta del SFTP donde van los audios del dia: <ruta>/<YYYYMMDD>.
    Si la ruta ya termina en una fecha de 8 digitos (uso manual antiguo), se reemplaza.
    """
    base = ruta_sftp.rstrip("/")
    if not fecha:
        return base
    partes = base.split("/")
    if partes[-1].isdigit() and len(partes[-1]) == 8:
        base = "/".join(partes[:-1])
    return f"{base}/{fecha.strftime(FORMATO_CARPETA_SFTP)}"


def codigos_excluidos(valor: str) -> Set[str]:
    return {codigo.strip().upper() for codigo in valor.split(",") if codigo.strip()}


def excluir_por_resultado(
    audios: Iterable[T],
    resultado_de: Callable[[T], Optional[str]],
    excluidos: Set[str],
) -> List[T]:
    """Deja fuera los audios cuya llamada termino en un resultado excluido (p. ej. NC, BV)."""
    if not excluidos:
        return list(audios)
    return [audio for audio in audios if (resultado_de(audio) or "").strip().upper() not in excluidos]


def indice_por_conversacion(
    archivos: Iterable[dict],
    conversacion_de: Callable[[str], Optional[str]],
) -> Dict[str, dict]:
    """Archivo del bucket de cada conversation_id; si hay varios, el primero listado."""
    indice: Dict[str, dict] = {}
    for archivo in archivos:
        conversacion = conversacion_de(archivo.get("name", ""))
        if conversacion and conversacion not in indice:
            indice[conversacion] = archivo
    return indice


def limitar(audios: List[T], maximo: int) -> List[T]:
    """Tope de audios por corrida; 0 o negativo = sin tope."""
    return audios[:maximo] if maximo and maximo > 0 else audios


def fecha_de_carpeta(nombre: str) -> Optional[date]:
    """Fecha de una carpeta de dia (YYYYMMDD, o DDMMYYYY de versiones antiguas); None si no lo es."""
    if len(nombre) != 8 or not nombre.isdigit():
        return None
    for formato in ("%Y%m%d", "%d%m%Y"):
        try:
            fecha = datetime.strptime(nombre, formato).date()
        except ValueError:
            continue
        if 2000 <= fecha.year <= 2100:
            return fecha
    return None


def carpetas_a_eliminar(nombres: Iterable[str], maximo: int, protegidas: Iterable[str] = ()) -> List[str]:
    """
    De las carpetas con nombre de fecha, las que sobran para quedar en `maximo` (las mas antiguas).
    Los nombres que no son fecha y las `protegidas` nunca se devuelven.
    """
    protegidas = set(protegidas)
    con_fecha = sorted(
        ((fecha_de_carpeta(n), n) for n in nombres if fecha_de_carpeta(n) is not None),
        reverse=True,
    )
    sobrantes = [n for _, n in con_fecha[max(maximo, 1):]]
    return [n for n in sobrantes if n not in protegidas]
