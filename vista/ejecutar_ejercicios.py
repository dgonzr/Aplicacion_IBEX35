from controlador.ejercicios1 import Ejercicios1
from controlador.ejercicios2 import Ejercicios2
from controlador.ejercicios3 import Ejercicios3
from controlador.ejercicios4 import Ejercicios4

class Practica:
    def __init__(self):
        self.entrega1 = Ejercicios1()
        self.entrega2 = Ejercicios2()
        self.entrega3 = Ejercicios3()
        self.entrega4 = Ejercicios4()

    def practica1(self):
        print("Ej 1a\n")
        self.entrega1.Ejercicio1a()
        print("Ej 1b\n")
        self.entrega1.Ejercicio1b()
        print("Ej 1c\n")
        self.entrega1.Ejercicio1c()
        print("Ej 2a\n")
        df = self.entrega1.Ejercicio2a()
        print("Ej 2b\n")
        self.entrega1.Ejercicio2b(df)
        print("Ej 2c\n")
        self.entrega1.Ejercicio2c(df)
        print("Ej 3\n")
        self.entrega1.Ejercicio3()
        print("Ej 4\n")
        self.entrega1.Ejercicio4()
        print("Ej 5a\n")
        self.entrega1.Ejercicio5a()
        print("Ej 5b\n")
        self.entrega1.Ejercicio5b()
        print("Ej 5c\n")
        self.entrega1.Ejercicio5c()
        print("Ej 5d\n")
        self.entrega1.Ejercicio5d()
        print("Ej 6\n")
        self.entrega1.Ejercicio6()
        print("Ej 7\n")
        self.entrega1.Ejercicio7()
        print("Ej 8\n")
        self.entrega1.Ejercicio8()
        print("Ej 9\n")
        self.entrega1.Ejercicio9()
        print("Ej 10\n")
        self.entrega1.Ejercicio10()
        print("Al hacer un inner join, las filas que no tienen valores de Fecha y Sector coincidentes " \
        "no se añaden, por lo que no hay nulos.\n")
        print("Ej 13\n")
        self.entrega1.Ejercicio13()
        pass

    def practica2(self):
        print("Ejercicio 1 práctica 2\n")
        self.entrega2.Ejercicio1()

    def practica3(self):
        print("Ejercicio 1 práctica 3\n")
        resultado, num_clusters_generados, k = self.entrega3.Ejercicio1()
        # comprobación pedida por consola
        print(f"Run ID en MLflow: {resultado['run_id']}")
        print(f"Número de agrupaciones configuradas (k): {k}")
        print(f"Número de agrupaciones generadas en predicciones: {num_clusters_generados}")
        print(f"Métrica Silhouette: {resultado['silhouette']:.4f}")

        print("Ejercicio 2 práctica 3\n")
        mejor_k, mejor_loss = self.entrega3.Ejercicio2()
        # comprobación por pantalla
        print(f"Número de agrupaciones (k) seleccionado por Hyperopt: {mejor_k}")
        print(f"Mejor Silhouette (distancia coseno) obtenida: {-mejor_loss:.4f}")
        print("Usando la distancia coseno en la métrica se obtiene un silhouette bajo debido a que los precios de apertura y cierre no tienen mucha" \
        "diferencia entre sí entonces el ángulo es pequeño y el coseno también. Por ello la métrica con distancia euclídea del ejercicio anterior" \
        "es mejor para este caso.\n")

        print("Ejercicio 3 práctica 3\n")
        self.entrega3.Ejercicio3()

        print("Ejercicio 4 práctica 3\n")
        resultado_v1 = self.entrega3.Ejercicio4()
        # comprobación de que obtenemos el mismo resultado que en el Ej1
        print(f"\nSilhouette obtenida con features v1: {resultado_v1['silhouette']:.4f}\n")

        print("Ejercicio 5 práctica 3\n")
        self.entrega3.Ejercicio5()

        print("Ejercicio 6 práctica 3\n")
        _, df_matriz = self.entrega3.Ejercicio6()
        print("La matriz de correlación de Pearson es:")
        # imprimo el dataframe y no la matriz como tal porque se ve mucho mejor así
        print(df_matriz)

        print("Ejercicio 7 práctica 3\n")
        correlacion = self.entrega3.Ejercicio7()
        print(f"La correlación entre Sentimiento y Return es: {correlacion}.\n")

        print("Ejercicio 8 práctica 3\n")
        correlacion = self.entrega3.Ejercicio8()
        print(f"La correlación entre RetMedioMes y SentMedioMes es: {correlacion}.\n")

        print("Ejercicio 9 práctica 3\n")
        print("Elijo las columnas RangeOpen, Return, Volume y Sentimiento que no son redundantes entre sí para hacer una agrupación" \
        " de días volátiles frente a días tranquilos.")
        dic = self.entrega3.Ejercicio9()
        print("Mejores resultados de KMeans y GaussianMixture evaluados con la métrica davies_bouldin:")
        print(dic)

    def practica4(self):
        # print("Ejercicio 1 práctica 4\n")
        # ej1 = self.entrega4.Ejercicio1()
        # print(f"Tipo de cambio EUR/USD : {ej1['eur_usd']:.4f}")
        # print(f"Fecha de lectura       : {ej1['fecha']}")
        # print(f"Hora de lectura        : {ej1['hora']}")
        # print(f"Día de la semana (0-6) : {ej1['dia_semana']}")

        # print("Ejercicio 2 práctica 4\n")
        # ej2 = self.entrega4.Ejercicio2()
        # print(f"Micro-lotes con datos : {ej2['lotes_con_datos']}")
        # print(f"Mensajes recibidos    : {ej2['mensajes_recibidos']}")
        # print(f"Lotes vacíos finales  : {ej2['lotes_vacios_finales']}")

        print("Ejercicio 3 práctica 4\n")
        registros, df_streaming = self.entrega4.Ejercicio3()
        print(f"Total de registros recogidos: {registros}\n")

        # print("Ejercicio 4 práctica 4\n")
        # self.entrega4.Ejercicio4(df_streaming)

        print("Ejercicio 5 práctica 4\n")
        filas_descartadas = self.entrega4.Ejercicio5(df_streaming)
        print(f"Número de filas descartadas: {filas_descartadas}")