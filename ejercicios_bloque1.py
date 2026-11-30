"""
Bloque 1: Validación de Conceptos Base — Unidad III
Pruebas independientes de Nivel Micro (Threading + Locks) y Nivel Macro (Scatter-Reduce).
"""

import multiprocessing as mp
import threading
from typing import List


def validar_nivel_micro(transacciones: List[int], num_hilos: int = 4, umbral: int = 600) -> int:
    """Valida la suma concurrente usando hilos locales y exclusión mutua."""
    acumulador_local = 0
    cerrojo = threading.Lock()
    tamano = len(transacciones) // num_hilos

    def trabajador(lote: List[int]) -> None:
        nonlocal acumulador_local
        suma_parcial = sum(monto for monto in lote if monto <= umbral)
        with cerrojo:
            acumulador_local += suma_parcial

    hilos = []
    for i in range(num_hilos):
        inicio = i * tamano
        fin = len(transacciones) if i == num_hilos - 1 else (i + 1) * tamano
        hilo = threading.Thread(target=trabajador, args=(transacciones[inicio:fin],))
        hilos.append(hilo)
        hilo.start()

    for hilo in hilos:
        hilo.join()

    return acumulador_local


def procesar_particion_macro(particion: List[int]) -> int:
    """Función ejecutada por cada proceso aislado en el pool."""
    return sum(monto for monto in particion if monto <= 600)


def validar_nivel_macro(transacciones: List[int], num_nodos: int = 3) -> int:
    """Valida el patrón Scatter-Reduce distribuido mediante procesos."""
    tamano = len(transacciones) // num_nodos
    particiones = [
        transacciones[i * tamano : (len(transacciones) if i == num_nodos - 1 else (i + 1) * tamano)]
        for i in range(num_nodos)
    ]
    with mp.Pool(processes=num_nodos) as pool:
        subtotales = pool.map(procesar_particion_macro, particiones)
    return sum(subtotales)


if __name__ == "__main__":
    datos_prueba = [120, 450, 780, 300, 90, 510, 850, 200] * 10000
    esperado = sum(x for x in datos_prueba if x <= 600)

    res_micro = validar_nivel_micro(datos_prueba)
    res_macro = validar_nivel_macro(datos_prueba)

    assert res_micro == esperado, f"Fallo en Nivel Micro: {res_micro} != {esperado}"
    assert res_macro == esperado, f"Fallo en Nivel Macro: {res_macro} != {esperado}"

    print(f"[OK] Validación Nivel Micro (Hilos + Lock)   : {res_micro:,}")
    print(f"[OK] Validación Nivel Macro (Scatter-Reduce) : {res_macro:,}")
