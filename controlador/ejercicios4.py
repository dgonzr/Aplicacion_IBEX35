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

    def Ejercicio3(self):
        df_streaming = ST.recoger_datos_streaming(
            host="localhost",
            port=8080,
            intervalo_segundos=5,
            max_lotes_vacios=3,
        )
        registros =  F.contar_filas(df_streaming)
        F.printschema(df_streaming)
        F.mostrar(df_streaming)

        return registros, df_streaming

    def Ejercicio4(self, df_streaming):
        df_origen = df_streaming # Ejecutar Ejercicio3()

        df_sesion = ST.calcular_valores_sesion(df_origen)
        F.mostrar(df_sesion)

    def Ejercicio5(self, df_streaming):
        F.delta_write(df_streaming, "modelo/data/lake/bronze/streaming", "overwrite", "false", "false") # Escribimos los datos crudos en la capa bronze
        total_filas = F.contar_filas(df_streaming)
        df_sin_nulos = F.eliminar_valores_nulos(df_streaming, ["ticker", "price", "high", "low", "volume"])

        condicion = (
            (F.col("price") > 0)
            & (F.col("high") > 0)
            & (F.col("low") > 0)
            & (F.col("volume") >= 0)
            & (F.col("low") <= F.col("high"))
            & (F.col("price") >= F.col("low"))
            & (F.col("price") <= F.col("high"))
        )
        df_limpio = F.filtrar_dataset_condicion(df_sin_nulos, condicion)    
        df_limpio = F.eliminar_filas_duplicadas(df_limpio)

        total_validos = F.contar_filas(df_limpio)
        filas_descartadas = total_filas - total_validos

        df_sesion_limpia = ST.calcular_valores_sesion(df_limpio)
        F.delta_write(df_sesion_limpia, "modelo/data/lake/silver/streaming", "overwrite", "false", "false") # Escribimos el dataframe limpio en la capa silver

        return filas_descartadas
        

                 