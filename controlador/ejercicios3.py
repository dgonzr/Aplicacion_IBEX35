from modelo.MachineLearning.funciones_ML import FuncionesML
from modelo.Base_datos.funciones_parquet import Funciones
import os
import random
import numpy as np

ML = FuncionesML()
F = Funciones()

# usamos una semilla desde el principio del programa para reproducibilidad de los modelos de ML
seed = 42
random.seed(seed)
np.random.seed(seed)

class Ejercicios3:
    def __init__(self):
        self.df_gold = F.delta_read("modelo/data/lake/gold")

    def Ejercicio1(self):
        df_bbva = F.filtrar_dataset(self.df_gold, "Ticker", "BBVA.MC")
        df_bbva = F.seleccionar_columnas(df_bbva, "Fecha", "Ticker", "Open", "Close")
        df_bbva = F.particion_unica_ordenada(df_bbva, "Fecha") # para que está igual ordenada y particionada que en el ejercicio 4

        # configuramos el experimento con mlflow    
        ML.configurar_mlflow("Ej1_BBVA")

        # entrenar sin Hyperopt utilizando k = 3 (días de subida, bajada y neutros)
        k = 3
        resultado = ML.entrenar_evaluar_clustering(
            df = df_bbva,
            feature_cols = ["Open", "Close"],
            k = k,
            seed = seed,
            tags_extra = {"ticker": "BBVA.MC", "ejercicio": "Ej1"}
        )

        predictions = resultado["predicciones"]
        num_clusters_generados = predictions.select("prediction").distinct().count()

        return resultado, num_clusters_generados, k

    def Ejercicio2(self):
        # leemos y filtramos el dataframe como en el ejercicio 1
        df_bbva = F.filtrar_dataset(self.df_gold, "Ticker", "BBVA.MC")
        df_bbva = F.seleccionar_columnas(df_bbva, "Fecha", "Ticker", "Open", "Close")

        # configurar experimento en MLflow para agrupar todas las pruebas de Hyperopt
        ML.configurar_mlflow("Ej2_Hyperopt_BBVA")

        # ejecutar búsqueda con Hyperopt (k en [2, 6]), usando Silhouette con distancia coseno
        resultado_opt = ML.optimizar_clustering_hyperopt(
            df = df_bbva,
            feature_cols = ["Open", "Close"],
            k_min = 2,
            k_max = 6,
            max_evals = 8,
            seed = seed,
            medida_distancia = "cosine",
            tags_extra = {"ticker": "BBVA.MC", "ejercicio": "Ej2"}
        )

        mejor_k = resultado_opt["mejor_k"]
        mejor_loss = min(resultado_opt["trials"].losses())

        return mejor_k, mejor_loss

    def Ejercicio3(self):
        # llama a la función creada para imprimir las runs del experimento
        ML.obtener_e_imprimir_runs(
            nombre_experimento="Ej2_Hyperopt_BBVA",
            nombre_metrica="silhouette",
            ascendente=False
        )

    def Ejercicio4(self):
        # preparamos las features con su clave (Ticker, Fecha) y las columnas del Ej1
        df_bbva = F.filtrar_dataset(self.df_gold, "Ticker", "BBVA.MC")
        df_bbva = F.seleccionar_columnas(df_bbva, "Fecha", "Ticker", "Open", "Close")

        # guardamos la versión 1 de las features
        ML.guardar_features(df_bbva, 1)

        # recuperamos la versión 1 y reentrenamos con la misma k y seed del Ej1
        df_v1 = ML.recuperar_features(1)

        ML.configurar_mlflow("Ej4_FeatureStore_BBVA")
        resultado_v1 = ML.entrenar_evaluar_clustering(
            df=df_v1,
            feature_cols=["Open", "Close"],
            k=3,
            seed=42,
        )

        return resultado_v1

        # Guardar las features con un número de versión favorece la reproducibilidad ya que , aunque en el futuro
        # se modifiquen las transformaciones o los datos de origen, siempre podamos recuperar el mismo conjunto
        # de entrada. Al combinar esa versión congelada con una semilla fija (seed=42) en KMeans
        # se elimina tanto la variación en los datos como el azar del algoritmo, garantizando idéntico resultado.
        # También hay que tener en cuenta la distribución en diferentes particiones de parquet, ya que si los datos
        # no están igual ordenados, la semilla del kmeans variará en cada partición. Por ello ordeno los datos en el 
        # ejercicio 1 y en la función de recuperar_features para que se vea el mismo resultado en ambos ejercicios.

    def Ejercicio5(self):

        # filtramos otra empresa de la capa gold
        df_santander = F.filtrar_dataset(self.df_gold, "Ticker", "SAN.MC")
        df_santander = F.seleccionar_columnas(df_santander, "Fecha", "Ticker", "Open", "Close")

        # configuramos un experimento distinto para separar los datos de SAN de los de BBVA
        ML.configurar_mlflow("Ej5_Hyperopt_SAN")

        # repetimos la búsqueda con Hyperopt + MLflow sobre el nuevo conjunto de datos
        ML.optimizar_clustering_hyperopt(
            df=df_santander,
            feature_cols=["Open", "Close"],
            k_min=2,
            k_max=6,
            max_evals=8,
            seed=42,
            tags_extra={"ticker": "SAN.MC", "ejercicio": "Ej5"}
        )

        # listamos todos los experimentos y mostramos la mejor run de cada uno
        ML.mostrar_mejores_runs_por_experimento()

        # Organizar las ejecuciones en experimentos separados por algoritmo y conjunto de datos
        # evita mezclar métricas obtenidas sobre empresas con rangos de precios
        # diferentes (como BBVA frente a SAN). De este modo, cada experimento actúa como un
        # contenedor aislado donde se optimiza el mejor 'k' para esa empresa concreta, y después
        # se puede comparar de forma limpia qué configuración funciona mejor en cada empresa.

    def Ejercicio6(self):
        df_gold = self.df_gold
        columnas_corr = ["Open", "High", "Low", "Close", "Volume", "Return", "RangeLow", "RangeOpen", "Sentimiento"]
        df_gold = F.añadir_columna(df_gold, "Return", (F.col("Close") - F.col("Open")) / F.col("Open"))
        df_gold = F.añadir_columna(df_gold, "RangeLow", (F.col("High") - F.col("Low")) / F.col("Low"))
        df_gold = F.añadir_columna(df_gold, "RangeOpen", (F.col("High") - F.col("Low")) / F.col("Open"))

        return ML.crear_matriz_corr(df_gold, columnas_corr)

    def Ejercicio7(self):
        df_gold = self.df_gold
        df_gold = F.añadir_columna(df_gold, "Return", (F.col("Close") - F.col("Open")) / F.col("Open"))
        return ML.correlacion(df_gold, "Sentimiento", "Return")

    def Ejercicio8(self):
        df_gold = self.df_gold
        df_gold = F.añadir_columna(df_gold, "Return", (F.col("Close") - F.col("Open")) / F.col("Open"))
        df_gold = F.añadir_columna(df_gold, "Mes", F.cambiar_fecha_mes("Fecha"))

        df_sector_mes = F.agrupar_y_promediar(df_gold, ["Sector", "Mes"], mapeo_medias={"Return": "RetMedioMes","Sentimiento": "SentMedioMes"})
        correlacion = ML.correlacion(df_sector_mes, "RetMedioMes", "SentMedioMes")
        return correlacion

    def Ejercicio9(self):
        from pyspark.sql import functions as spark_F

        df_gold = self.df_gold
        df_gold = F.añadir_columna(df_gold, "Return", (F.col("Close") - F.col("Open")) / F.col("Open"))
        df_gold = F.añadir_columna(df_gold, "RangeOpen", (F.col("High") - F.col("Low")) / F.col("Open"))
        # Logaritmo sobre Volume para evitar que los outliers de empresas grandes arruinen el clustering
        df_gold = F.añadir_columna(df_gold, "LogVolume", spark_F.log1p(F.col("Volume")))

        columnas_interes = ["LogVolume", "Return", "RangeOpen", "Sentimiento"]

        df_escalado, cols_escaladas = ML.escalar_features(
            df_gold,
            feature_cols=columnas_interes,
            output_col="features"
        )

        dic = {}
        for algoritmo in ["KMeans", "GaussianMixture"]:
            exp_name = f"Ej9_{algoritmo}_Escalado"
            ML.configurar_mlflow(exp_name)

            res = ML.optimizar_clustering_hyperopt(
                df=df_escalado,
                feature_cols=cols_escaladas,
                metrica="davies_bouldin",  # menor = mejor
                k_min=2,
                k_max=5,
                max_evals=8,
                seed=seed,
                tags_extra={"ejercicio": "Ej9", "escalado": "StandardScaler"},
                algoritmo=algoritmo
            )

            mejor_k = res["mejor_k"]
            mejor_db = min(res["trials"].losses())
            dic[algoritmo] = {"mejor_k": mejor_k, "davies_bouldin": round(mejor_db, 4)}

            # ascendente=True porque en Davies-Bouldin menor es mejor
            ML.obtener_e_imprimir_runs(
                nombre_experimento=exp_name,
                nombre_metrica="davies_bouldin",
                ascendente=True
            )

            # Reentrenamos con el mejor k para ver el perfil real de cada clúster
            mejor_modelo = ML.entrenar_evaluar_clustering(
                df=df_escalado,
                feature_cols=cols_escaladas,
                k=mejor_k,
                seed=seed,
                algoritmo=algoritmo,
                metrica="davies_bouldin",
                tags_extra={"ejercicio": "Ej9_mejor_modelo", "escalado": "StandardScaler"}
            )
        
            df_mejor_modelo = F.agrupar_y_promediar(
                mejor_modelo["predicciones"], ["prediction"], 
                mapeo_medias={"Return": "Return_medio", "RangeOpen" : "Volatilidad_media" , "Sentimiento": "Sentimiento_medio", "Volume" : "Volumen_medio"}
            )
            df_mejor_modelo = F.ordenar(df_mejor_modelo, "prediction")
            F.mostrar(df_mejor_modelo)

            F.mostrar(F.contar_por_grupo(mejor_modelo["predicciones"], "prediction"))
            
        return dic
