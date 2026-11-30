"""
Proyecto Evaluativo Unidad III: "Análisis Híbrido de Transacciones"
Materia: Cómputo de Alto Rendimiento

Arquitectura:
  - Nivel Macro (Distribuido): Orquestador Scatter-Reduce con multiprocessing.Pool (3 nodos).
  - Nivel Micro (Compartido): 4 hilos locales por nodo sincronizados con threading.Lock().
  - Benchmarking: Compara Secuencial Puro vs. Distribuido Básico vs. Híbrido Óptimo.
"""

import multiprocessing as mp
import threading
import time
from typing import List, Tuple

UMBRAL_VALIDACION = 600
CANTIDAD_NODOS = 3
HILOS_POR_NODO = 4
ITERACIONES_BENCHMARK = 3


def particionar_datos(registros: List[int], num_bloques: int) -> List[List[int]]:
    """
    Divide una lista en `num_bloques` segmentos contiguos asegurando que
    ningún elemento residual se pierda si la división no es exacta.
    """
    total = len(registros)
    tamano_bloque = total // num_bloques
    bloques = []
    for idx in range(num_bloques):
        inicio = idx * tamano_bloque
        fin = total if idx == num_bloques - 1 else (idx + 1) * tamano_bloque
        bloques.append(registros[inicio:fin])
    return bloques


# ==============================================================================
# ESCENARIO 1: EJECUCIÓN SECUENCIAL PURA (Línea Base)
# ==============================================================================
def ejecutar_secuencial(dataset: List[int]) -> int:
    """Procesamiento lineal estándar mediante un único hilo de ejecución."""
    acumulado_valido = 0
    for monto in dataset:
        if monto <= UMBRAL_VALIDACION:
            acumulado_valido += monto
    return acumulado_valido


# ==============================================================================
# ESCENARIO 2: EJECUCIÓN DISTRIBUIDA BÁSICA (Solo Nivel Macro - Procesos)
# ==============================================================================
def trabajador_distribuido_simple(segmento: List[int]) -> int:
    """Cada nodo procesa de manera secuencial su segmento sin usar hilos."""
    return sum(monto for monto in segmento if monto <= UMBRAL_VALIDACION)


def ejecutar_distribuido_basico(dataset: List[int]) -> Tuple[int, List[int]]:
    """Orquestador Scatter-Reduce empleando únicamente multiprocessing."""
    bloques = particionar_datos(dataset, CANTIDAD_NODOS)
    with mp.Pool(processes=CANTIDAD_NODOS) as cluster:
        subtotales_nodos = cluster.map(trabajador_distribuido_simple, bloques)
    total_consolidado = sum(subtotales_nodos)
    return total_consolidado, subtotales_nodos


# ==============================================================================
# ESCENARIO 3: EJECUCIÓN HÍBRIDA ÓPTIMA (Nivel Macro + Nivel Micro)
# ==============================================================================
def trabajador_nodo_hibrido(segmento_nodo: List[int]) -> int:
    """
    Nivel Micro: El nodo físico reparte su segmento entre 4 hilos locales
    en memoria compartida y consolida mediante exclusión mutua (Lock).
    """
    subtotal_local = 0
    cerrojo_nodo = threading.Lock()

    def rutina_hilo(sub_segmento: List[int]) -> None:
        nonlocal subtotal_local
        # Acumulación privada en registro local para minimizar contención del Lock
        suma_parcial_hilo = sum(monto for monto in sub_segmento if monto <= UMBRAL_VALIDACION)
        # Sección Crítica: actualización atómica única por hilo
        with cerrojo_nodo:
            subtotal_local += suma_parcial_hilo

    sub_bloques = particionar_datos(segmento_nodo, HILOS_POR_NODO)
    pool_hilos = []
    for sub in sub_bloques:
        hilo = threading.Thread(target=rutina_hilo, args=(sub,))
        pool_hilos.append(hilo)
        hilo.start()

    for hilo in pool_hilos:
        hilo.join()

    return subtotal_local


def ejecutar_hibrido_optimo(dataset: List[int]) -> Tuple[int, List[int]]:
    """Orquestador Híbrido: Scatter -> (Procesos x Hilos) -> Reduce."""
    bloques = particionar_datos(dataset, CANTIDAD_NODOS)
    with mp.Pool(processes=CANTIDAD_NODOS) as cluster:
        subtotales_nodos = cluster.map(trabajador_nodo_hibrido, bloques)
    total_consolidado = sum(subtotales_nodos)
    return total_consolidado, subtotales_nodos


# ==============================================================================
# MOTOR DE BENCHMARKING Y VALIDACIÓN DE CORRECTNESS
# ==============================================================================
def evaluar_rendimiento(funcion, *args) -> Tuple[float, object]:
    """Ejecuta una función múltiples veces y retorna el promedio de tiempo y su salida."""
    registros_tiempo = []
    resultado_final = None
    for _ in range(ITERACIONES_BENCHMARK):
        t_inicio = time.perf_counter()
        resultado_final = funcion(*args)
        t_fin = time.perf_counter()
        registros_tiempo.append(t_fin - t_inicio)
    promedio = sum(registros_tiempo) / len(registros_tiempo)
    return promedio, resultado_final


if __name__ == "__main__":
    print("=================================================================")
    print("       PIPELINE HÍBRIDO DE ANÁLISIS DE TRANSACCIONES             ")
    print("=================================================================")

    # Dataset global: 8 transacciones base * 450,000 = 3,600,000 transacciones
    # Montos válidos (<= 600): 120 + 450 + 300 + 90 + 510 + 200 = 1,670
    # Total esperado: 1,670 * 450,000 = 751,500,000
    dataset_global = [120, 450, 780, 300, 90, 510, 850, 200] * 450000
    total_esperado = 751_500_000

    print(f"Total de transacciones cargadas : {len(dataset_global):,}")
    print(f"Topología Híbrida               : {CANTIDAD_NODOS} Nodos x {HILOS_POR_NODO} Hilos ({CANTIDAD_NODOS * HILOS_POR_NODO} flujos)")
    print(f"Repeticiones por escenario      : {ITERACIONES_BENCHMARK}\n")

    # 1. Escenario Secuencial Puro
    t_sec, total_sec = evaluar_rendimiento(ejecutar_secuencial, dataset_global)

    # 2. Escenario Distribuido Básico
    t_dist, (total_dist, sub_dist) = evaluar_rendimiento(
        ejecutar_distribuido_basico, dataset_global
    )

    # 3. Escenario Híbrido Óptimo
    t_hib, (total_hib, sub_hib) = evaluar_rendimiento(
        ejecutar_hibrido_optimo, dataset_global
    )

    # Verificación estricta de Correctness (0% pérdida de datos)
    assert total_sec == total_dist == total_hib == total_esperado, (
        f"Error de exactitud: Sec={total_sec}, Dist={total_dist}, Hib={total_hib}"
    )

    # Cálculo de Speedup (Sp = T_secuencial / T_paralelo)
    speedup_dist = t_sec / t_dist
    speedup_hib = t_sec / t_hib

    print(f"Subtotales Distribuido (3 nodos) : {sub_dist}")
    print(f"Subtotales Híbrido (3x4 flujos)  : {sub_hib}")
    print(f"Gran Total Consolidado (Reduce)  : {total_hib:,} [EXACTO - SIN PÉRDIDA]\n")

    print("-----------------------------------------------------------------")
    print(f"{'Escenario':<28} | {'Tiempo (s)':>10} | {'Speedup':>9} | {'Total':>13}")
    print("-----------------------------------------------------------------")
    print(f"{'1. Secuencial Puro (1x1)':<28} | {t_sec:>10.4f} | {'1.00x':>9} | {total_sec:>13,}")
    print(f"{'2. Distribuido Básico (3x1)':<28} | {t_dist:>10.4f} | {speedup_dist:>8.2f}x | {total_dist:>13,}")
    print(f"{'3. Híbrido Óptimo (3x4)':<28} | {t_hib:>10.4f} | {speedup_hib:>8.2f}x | {total_hib:>13,}")
    print("-----------------------------------------------------------------")
