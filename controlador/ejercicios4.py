from modelo.Base_datos.funciones_parquet import Funciones
from modelo.Streaming.funciones_streaming import FuncionesStreaming
import os
import random
import numpy as np

F = Funciones()
ST = FuncionesStreaming()

class Ejercicios4:
    def Ejercicio1(self):
        eur_usd = ST.obtener_tipo_cambio_eur_usd()
        fecha, hora, dia_semana = ST.obtener_marca_temporal()

        return {
            "eur_usd": eur_usd,
            "fecha": fecha,
            "hora": hora,
            "dia_semana": dia_semana,
        }

    def Ejercicio2(self):
        return ST.consumir_socket_pprint(
            host="localhost",
            port=8080,
            intervalo_segundos=5,
            max_lotes_vacios=3,
        )

                 