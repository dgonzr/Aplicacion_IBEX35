from datetime import datetime
import yfinance as yf
from modelo.Base_datos.sesion_spark import spark
from pyspark.streaming import StreamingContext
from pyspark.sql.types import *
from modelo.Base_datos.funciones_parquet import Funciones
from pyspark.sql.window import Window
from pyspark.sql.functions import *
from delta.tables import DeltaTable

F = Funciones()

class FuncionesStreaming:
    def obtener_tipo_cambio_eur_usd(self) -> float:
        """Devuelve el tipo de cambio EUR/USD en tiempo real."""
        ticker = yf.Ticker("EURUSD=X")
        try:
            precio = ticker.fast_info["last_price"]
            if precio is not None:
                return float(precio)
        except Exception:
            pass

    def obtener_marca_temporal(self) -> tuple[str, str, int]:
        """Devuelve (fecha, hora, dia_semana) del instante actual."""
        ahora = datetime.now()
        fecha = ahora.strftime("%Y-%m-%d")
        hora = ahora.strftime("%H:%M:%S")
        dia_semana = ahora.weekday()
        return fecha, hora, dia_semana

    def consumir_socket_pprint(self, host: str = "localhost", port: int = 8080, intervalo_segundos: int = 5, max_lotes_vacios: int = 3) -> dict:
        """Recibe datos en tiempo real por socket, los muestra con pprint() y detiene el StreamingContext al superar el umbral de micro-lotes vacíos."""
        spark.conf.set("spark.storage.replication", "1")
        sc = spark.sparkContext
        sc.setLogLevel("ERROR")

        ssc = StreamingContext(sc, intervalo_segundos)
        lineas = ssc.socketTextStream(host, port)

        # Operación de salida para mostrar por consola los registros de cada micro-lote
        lineas.pprint()

        estado = {
            "lotes_vacios": 0,
            "lotes_con_datos": 0,
            "mensajes_recibidos": 0,
            "parar": False,
        }

        def controlar_inactividad(rdd):
            if estado["parar"]:
                return
            if rdd.isEmpty():
                estado["lotes_vacios"] += 1
                print(
                    f"[Streaming] Micro-lote vacío ({estado['lotes_vacios']}/{max_lotes_vacios})"
                )
                if estado["lotes_vacios"] >= max_lotes_vacios:
                    estado["parar"] = True
            else:
                estado["lotes_vacios"] = 0
                estado["lotes_con_datos"] += 1
                estado["mensajes_recibidos"] += rdd.count()

        lineas.foreachRDD(controlar_inactividad)

        ssc.start()
        while not estado["parar"]:
            ssc.awaitTerminationOrTimeout(1)

        # Parada ordenada desde el hilo principal manteniendo activo el SparkContext
        ssc.stop(stopSparkContext=False, stopGraceFully=True)

        return {
            "lotes_con_datos": estado["lotes_con_datos"],
            "mensajes_recibidos": estado["mensajes_recibidos"],
            "lotes_vacios_finales": estado["lotes_vacios"],
        }

    def recoger_datos_streaming(self, host: str = "localhost", port: int = 8080, intervalo_segundos: int = 5, max_lotes_vacios: int = 3):
        """Recibe todas las cotizaciones JSON del socket, las enriquece con fecha, hora, día de la semana y EUR/USD en tiempo real, 
        y devuelve un único DataFrame consolidado."""
        spark.conf.set("spark.storage.replication", "1")
        sc = spark.sparkContext
        sc.setLogLevel("ERROR")

        esquema_entrada = StructType([
            StructField("ticker", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("high", DoubleType(), True),
            StructField("low", DoubleType(), True),
            StructField("volume", LongType(), True),
        ])

        esquema_salida = StructType([
            StructField("ticker", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("high", DoubleType(), True),
            StructField("low", DoubleType(), True),
            StructField("volume", LongType(), True),
            StructField("eur_usd", DoubleType(), True),
            StructField("fecha", StringType(), True),
            StructField("hora", StringType(), True),
            StructField("dia_semana", IntegerType(), True),
            StructField("num_lote", IntegerType(), True),
        ])

        ssc = StreamingContext(sc, intervalo_segundos)
        lineas = ssc.socketTextStream(host, port)

        estado = {
            "lotes_vacios": 0,
            "num_lote": 0,
            "parar": False,
        }
        registros_consolidados = []

        def procesar_rdd(rdd):
            if estado["parar"]:
                return

            if rdd.isEmpty():
                estado["lotes_vacios"] += 1
                print(
                    f"[Ej3] Micro-lote vacío ({estado['lotes_vacios']}/{max_lotes_vacios})"
                )
                if estado["lotes_vacios"] >= max_lotes_vacios:
                    estado["parar"] = True
                return

            estado["lotes_vacios"] = 0
            estado["num_lote"] += 1

            # Datos de contexto en el instante de llegada del micro-lote
            eur_usd = self.obtener_tipo_cambio_eur_usd()
            fecha, hora, dia_semana = self.obtener_marca_temporal()

            df_lote = (
                spark.read.schema(esquema_entrada)
                .json(rdd)
                .withColumn("eur_usd", F.convertir_a_columna(eur_usd))
                .withColumn("fecha", F.convertir_a_columna(fecha))
                .withColumn("hora", F.convertir_a_columna(hora))
                .withColumn("dia_semana", F.convertir_a_columna(dia_semana))
                .withColumn("num_lote", F.convertir_a_columna(estado["num_lote"]))
            )

            # Materializamos en memoria mientras el StreamingContext sigue activo
            filas = df_lote.collect()
            registros_consolidados.extend(filas)
            print(
                f"[Ej3] Lote {estado['num_lote']} procesado: {len(filas)} registros | EUR/USD={eur_usd:.4f} | {hora}"
            )

        lineas.foreachRDD(procesar_rdd)

        ssc.start()
        while not estado["parar"]:
            ssc.awaitTerminationOrTimeout(1)

        ssc.stop(stopSparkContext=False, stopGraceFully=True)

        return spark.createDataFrame(registros_consolidados, schema=esquema_salida)


    def calcular_valores_sesion(self, df_streaming):
        """Calcula Open, High, Low, Close y Volume de sesión por empresa y fecha a partir de los registros recogidos en el flujo."""
        # Índice auxiliar para preservar el orden de llegada dentro de un mismo micro-lote
        df_ordenado = df_streaming.withColumn("_orden", monotonically_increasing_id())

        ventana_sesion = (
            Window.partitionBy("ticker", "fecha")
            .orderBy("num_lote", "hora", "_orden")
            .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
        )

        df_con_extremos = (
            df_ordenado.withColumn("_open", first("price", ignorenulls=True).over(ventana_sesion))
            .withColumn("_close", last("price", ignorenulls=True).over(ventana_sesion))
        )

        df_sesion = (
            df_con_extremos.groupBy("ticker", "fecha")
            .agg(
                first("_open").alias("Open"),
                max("high").alias("High"),
                min("low").alias("Low"),
                first("_close").alias("Close"),
                sum("volume").alias("Volume"),
                round(avg("eur_usd"), 4).alias("EUR_USD"),
                first("dia_semana").alias("Dia_Semana"),
                count("*").alias("Num_Actualizaciones"),
            )
            .withColumnRenamed("ticker", "Ticker")
            .withColumnRenamed("fecha", "Fecha")
            .orderBy("Ticker", "Fecha")
        )

        return df_sesion