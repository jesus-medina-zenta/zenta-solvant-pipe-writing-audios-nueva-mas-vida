from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

from src.utils.seleccion import carpeta_del_dia, codigos_excluidos, excluir_por_resultado, fecha_objetivo, indice_por_conversacion, limitar

ZONA = "America/Santiago"
BASE = "/upload/Cyber/Audios"


class TestFechaObjetivo:
    def test_sin_configurar_usa_hoy_en_chile(self):
        # 23:30 UTC del 13 son las 20:30 del 13 en Chile.
        ahora = datetime(2026, 10, 13, 23, 30, tzinfo=timezone.utc)
        assert fecha_objetivo(None, BASE, ZONA, ahora) == date(2026, 10, 13)

    def test_de_madrugada_en_utc_sigue_siendo_el_dia_anterior_en_chile(self):
        ahora = datetime(2026, 10, 14, 1, 0, tzinfo=timezone.utc)
        assert fecha_objetivo(None, BASE, ZONA, ahora) == date(2026, 10, 13)

    @pytest.mark.parametrize("valor", ["13102026", "20261013", "2026-10-13"])
    def test_fecha_configurada_tiene_prioridad(self, valor):
        assert fecha_objetivo(valor, BASE, ZONA) == date(2026, 10, 13)

    def test_fecha_al_final_de_la_ruta_se_respeta(self):
        assert fecha_objetivo(None, BASE + "/08102026", ZONA) == date(2026, 10, 8)

    def test_fecha_invalida_falla(self):
        with pytest.raises(ValueError):
            fecha_objetivo("13-10-26", BASE, ZONA)


class TestExclusionPorResultado:
    AUDIOS = [SimpleNamespace(id=i, resultado=r) for i, r in enumerate(["PP", "NC", "BV", "IN", None, "bv "])]

    def test_no_sube_nc_ni_buzon_de_voz(self):
        quedan = excluir_por_resultado(self.AUDIOS, lambda a: a.resultado, codigos_excluidos("NC,BV"))
        assert [a.resultado for a in quedan] == ["PP", "IN", None]

    def test_sin_exclusiones_pasan_todos(self):
        assert len(excluir_por_resultado(self.AUDIOS, lambda a: a.resultado, codigos_excluidos(""))) == 6

    def test_lista_de_codigos_tolera_espacios_y_minusculas(self):
        assert codigos_excluidos(" nc , BV,") == {"NC", "BV"}


def _conv(nombre):
    import re
    m = re.search(r"(conv_[a-zA-Z0-9]+)", nombre)
    return m.group(1) if m else None


def test_indice_por_conversacion_una_entrada_por_conversacion():
    archivos = [
        {"name": "audios/conv_aaa.mp3"},
        {"name": "audios/conv_bbb.mp3"},
        {"name": "audios/conv_aaa_copia.mp3"},
        {"name": "audios/sin_id.mp3"},
    ]
    indice = indice_por_conversacion(archivos, _conv)
    assert set(indice) == {"conv_aaa", "conv_bbb"}
    assert indice["conv_aaa"]["name"] == "audios/conv_aaa.mp3"


def test_limitar_cero_es_sin_tope():
    assert limitar([1, 2, 3], 0) == [1, 2, 3]
    assert limitar([1, 2, 3], 2) == [1, 2]


class TestCarpetaDelDia:
    def test_carpeta_en_formato_yyyymmdd(self):
        assert carpeta_del_dia("/upload/Grabaciones_vig", date(2026, 11, 5)) == "/upload/Grabaciones_vig/20261105"

    def test_tolera_slash_final(self):
        assert carpeta_del_dia("/upload/Grabaciones_vig/", date(2026, 10, 29)) == "/upload/Grabaciones_vig/20261029"

    @pytest.mark.parametrize("sufijo", ["08102026", "20261008"])
    def test_reemplaza_fecha_al_final_de_la_ruta(self, sufijo):
        ruta = "/upload/Grabaciones_vig/" + sufijo
        assert carpeta_del_dia(ruta, date(2026, 10, 8)) == "/upload/Grabaciones_vig/20261008"

    def test_sin_fecha_devuelve_la_ruta_base(self):
        assert carpeta_del_dia("/upload/Grabaciones_vig/", None) == "/upload/Grabaciones_vig"
