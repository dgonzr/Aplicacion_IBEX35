import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.stat import Correlation 
from hyperopt import fmin, tpe, hp, Trials, STATUS_OK
import os
import numpy as np
import pandas as pd
from modelo.Base_datos.funciones_parquet import Funciones
from sklearn.cluster import DBSCAN
from pyspark.ml.clustering import GaussianMixture
from sklearn.metrics import davies_bouldin_score
from pyspark.ml.functions import vector_to_array

F = Funciones()

class FuncionesML:
    def configurar_mlflow(self, nombre: str, ruta: str = "mlruns"):
        """Configura la ruta de seguimiento y crea el experimento."""
        # para poder guardar las runs en la carpeta mlruns
        os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"

        mlflow.set_tracking_uri(ruta)
        mlflow.set_experiment(nombre)

    def crear_pipeline(self, feature_cols: list, k: int, seed: int = 42, algoritmo: str = "KMeans") -> Pipeline:
        """Construye un Pipeline con VectorAssembler y el KMeans o GaussianMixture."""
        assembler = VectorAssembler(inputCols = feature_cols, outputCol = "clustering_features")
        if algoritmo == "KMeans":
            estimador = KMeans(featuresCol = "clustering_features", predictionCol = "prediction", k = k, seed = seed)
        elif algoritmo == "GaussianMixture":
            estimador = GaussianMixture(featuresCol="clustering_features", predictionCol="prediction", k=k, seed=seed, maxIter=100, tol=1e-4)
        else:
            raise ValueError("Algoritmo no compatible")
        
        return Pipeline(stages = [assembler, estimador])

    def calcular_davies_bouldin(self, predicciones) -> float:
        """Calcula el índice Davies-Bouldin (menor valor = mejor separación entre clústeres)."""
        filas = predicciones.select("clustering_features", "prediction").collect()
        X = np.array([row["clustering_features"].toArray() for row in filas])
        labels = np.array([row["prediction"] for row in filas])

        if len(set(labels)) < 2:
            return 999.0
        return float(davies_bouldin_score(X, labels))

    def entrenar_evaluar_clustering(self, df, feature_cols: list, k: int = 3, seed: int = 42, algoritmo: str = "KMeans", metrica: str = "silhouette", medida_distancia: str = "squaredEuclidean", tags_extra: dict = None):
        """Entrena y evalúa un Pipeline reutilizando crear_pipeline y registra la run en MLflow."""
        with mlflow.start_run(run_name=f"{algoritmo}_k{k}") as run:
            pipeline = self.crear_pipeline(feature_cols ,k, seed, algoritmo)
            modelo = pipeline.fit(df)
            predicciones = modelo.transform(df)

            if metrica == "silhouette":
                evaluator = ClusteringEvaluator(
                    featuresCol="clustering_features",
                    predictionCol="prediction",
                    metricName="silhouette",
                    distanceMeasure=medida_distancia
                )
                score = float(evaluator.evaluate(predicciones))
            elif metrica == "davies_bouldin":
                score = self.calcular_davies_bouldin(predicciones)
            else:
                raise ValueError(f"Métrica no soportada: {metrica}")

            mlflow.log_param("algoritmo", algoritmo)
            mlflow.log_param("k", k)
            mlflow.log_param("seed", seed)
            mlflow.log_param("metrica", metrica)
            if metrica == "silhouette":
                mlflow.log_param("medida_distancia", medida_distancia)

            mlflow.log_metric(metrica, score)
            if tags_extra:
                mlflow.set_tags(tags_extra)

            mlflow.spark.log_model(modelo, artifact_path="model")

            return {
                "run_id": run.info.run_id,
                "algoritmo": algoritmo,
                "k": k,
                "metrica": metrica, 
                "score": score,                 
                "silhouette": score if metrica == "silhouette" else None,
                "modelo": modelo,
                "predicciones": predicciones
            }
        

    def optimizar_clustering_hyperopt(self, df, feature_cols: list, metrica: str = "silhouette", k_min: int = 2, k_max: int = 6, max_evals: int = 8, seed: int = 42, medida_distancia: str = "squaredEuclidean", tags_extra: dict = None, algoritmo: str = "KMeans"):
        """Busca automáticamente el mejor k con Hyperopt para KMeans o GaussianMixture y registra en MLflow."""
        # Espacio de búsqueda: enteros entre k_min y k_max
        space = {
            "k": hp.quniform("k", k_min, k_max, 1)
        }
        minimizar = (metrica == "davies_bouldin") # decide si la métrica maximiza o minimiza

        def objective(params):
            k = int(params["k"])
            resultado = self.entrenar_evaluar_clustering(
                df=df,
                feature_cols=feature_cols,
                k=k,
                seed=seed,
                algoritmo=algoritmo,
                metrica=metrica,
                medida_distancia=medida_distancia,
                tags_extra=tags_extra
            )
            loss = resultado["score"] if minimizar else -resultado["score"]
            return {"loss": loss, "status": STATUS_OK}

        trials = Trials()

        # Fija el generador de números del algoritmo de búsqueda (TPE) para reproducibilidad
        best = fmin(
            fn=objective,
            space=space,
            algo=tpe.suggest,
            max_evals=max_evals,
            trials=trials,
            rstate=np.random.default_rng(seed)
        )

        mejor_k = int(best["k"])
        return {
            "mejor_k": mejor_k,
            "best_raw": best,
            "trials": trials
        }

    def obtener_e_imprimir_runs(self, nombre_experimento: str, nombre_metrica: str = None, ascendente: bool = False):
        """Recupera todas las runs de un experimento en MLflow, las ordena por la métrica
           indicada e imprime el run_id, los parámetros almacenados y el valor de la métrica."""
        
        # garantiza que MLflow apunta a la ruta local ./mlruns aunque se ejecute de forma aislada
        self.configurar_mlflow(nombre_experimento)

        experiment = mlflow.get_experiment_by_name(nombre_experimento)
        if experiment is None:
            print(f"No se encontró el experimento '{nombre_experimento}'.")
            return None

        # recupera las runs del experimento como DataFrame de pandas
        runs_df = mlflow.search_runs(experiment_ids=[experiment.experiment_id], filter_string="status = 'FINISHED'")

        if runs_df.empty:
            print(f"El experimento '{nombre_experimento}' no tiene runs registradas.")
            return runs_df

        # identifica la columna de métrica por la que se va a ordenar
        cols_metricas = [c for c in runs_df.columns if c.startswith("metrics.")]
        if nombre_metrica:
            col_metrica = f"metrics.{nombre_metrica}"
        elif cols_metricas:
            col_metrica = cols_metricas[0]
        else:
            print("No se encontraron métricas registradas en las runs.")
            return runs_df

        # ordena las ejecuciones según el valor de la métrica (de mayor a menor por defecto)
        runs_df_sorted = runs_df.sort_values(
            by=col_metrica,
            ascending=ascendente,
            na_position="last"
        )

        # extrae dinámicamente todas las columnas de parámetros guardados
        cols_params = [c for c in runs_df_sorted.columns if c.startswith("params.")]
        etiqueta_metrica = col_metrica.replace("metrics.", "")

        print(f"\nRuns del experimento '{nombre_experimento}' (ordenadas por {etiqueta_metrica}):")
        print("-" * 85)

        for _, row in runs_df_sorted.iterrows():
            run_id = row["run_id"]
            valor_metrica = row[col_metrica]

            # Recopila todos los parámetros almacenados en esa run
            params_run = {
                col.replace("params.", ""): row[col]
                for col in cols_params
                if pd.notna(row[col])
            }

            print(f"Run ID     : {run_id}")
            print(f"Parámetros : {params_run}")
            print(f"{etiqueta_metrica:<11}: {valor_metrica:.4f}")
            print("-" * 85)

        return runs_df_sorted

    def guardar_features(self, df, version: int, ruta: str = "modelo/data/lake/features"):
        """Guarda las features en Parquet añadiendo la columna version."""
        df_version = F.añadir_columna(df, "version", F.convertir_a_columna(version))
        F.parquet_write(df_version, ruta, "append")

    def recuperar_features(self, version: int, ruta: str = "modelo/data/lake/features"):
        """Lee la tabla de features y filtra por la versión indicada."""
        df_features = F.parquet_read(ruta)
        df_features = F.filtrar_dataset(df_features, "version", version)
        df_features = F.eliminar_filas_duplicadas(df_features) # eliminamos filas duplicadas por si al guardar los datos con append, por hacer alguna prueba de más hayan quedado filas repetidas
        return F.particion_unica_ordenada(df_features, "Fecha")
    
    def mostrar_mejores_runs_por_experimento(self):
        """Lista todos los experimentos disponibles y muestra la mejor run de cada uno."""
        mlflow.set_tracking_uri("mlruns")

       # buscamos los experimentos
        experimentos = mlflow.search_experiments()

        print("\nExperimentos disponibles en MLflow:")
        for exp in experimentos:
            print(f" - ID: {exp.experiment_id} | Nombre: {exp.name}")

        print("\nMejor run por experimento:")
        print("-" * 80)
        for exp in experimentos:
            runs_df = mlflow.search_runs(experiment_ids=[exp.experiment_id], filter_string="status = 'FINISHED'")
            if runs_df.empty:
                continue

            # detecta automáticamente la métrica usada en ese experimento (silhouette o silhouette_cosine)
            cols_metricas = [c for c in runs_df.columns if c.startswith("metrics.")]
            if not cols_metricas:
                continue

            col_metrica = cols_metricas[0]
            asc = (col_metrica == "metrics.davies_bouldin")
            mejor_run = runs_df.sort_values(by=col_metrica, ascending=asc).iloc[0]

            cols_params = [c for c in runs_df.columns if c.startswith("params.")]
            params_run = {
                c.replace("params.", ""): mejor_run[c]
                for c in cols_params
                if pd.notna(mejor_run[c])
            }
            etiqueta_metrica = col_metrica.replace("metrics.", "")

            print(f"Experimento : {exp.name}")
            print(f"Mejor Run ID: {mejor_run['run_id']}")
            print(f"Parámetros  : {params_run}")
            print(f"{etiqueta_metrica:<12}: {mejor_run[col_metrica]:.4f}")
            print("-" * 80)

    def crear_matriz_corr(self, df, columnas: list):
        """Devuelve la matriz y un dataframe de Pandas de la correlación de Pearson entre las columnas pasadas."""
        cols = columnas
        vec = VectorAssembler(inputCols=cols, outputCol="features").transform(df)
        matriz = Correlation.corr(vec, "features").head()[0]
        matriz_np = matriz.toArray()

        # Devolvemos tanto el array de numpy como un DataFrame de pandas etiquetado para verlo claro
        df_matriz = pd.DataFrame(matriz_np, index=cols, columns=cols)
        return matriz_np, df_matriz

    def correlacion(self, df, col1:str, col2: str):
        """Devuelve la correlación entre dos columnas de un dataframe."""
        return df.stat.corr(col1, col2) 

    def escalar_features(self, df, feature_cols: list, output_col: str = "features"):
        """Ensambla las columnas indicadas y las normaliza con StandardScaler."""
        assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features")
        df_vec = assembler.transform(df)

        scaler = StandardScaler(
            inputCol="raw_features",
            outputCol=output_col,
            withMean=True,
            withStd=True
        )
        df_scaled = scaler.fit(df_vec).transform(df_vec)

        # Convertimos el vector escalado de nuevo a columnas numéricas individuales
        df_out = df_scaled.withColumn("_arr", vector_to_array(output_col))
        cols_escaladas = [f"{c}_esc" for c in feature_cols]
        for i, col_esc in enumerate(cols_escaladas):
            df_out = df_out.withColumn(col_esc, F.col("_arr")[i])

        return df_out.drop("raw_features", output_col, "_arr"), cols_escaladas


    

