# Análisis Híbrido de Transacciones — Arquitectura Paralela (Unidad III)

Implementación de una arquitectura de software paralela híbrida en Python para el procesamiento masivo de **3,600,000 transacciones financieras**, combinando dos niveles de paralelismo:

* **Nivel Macro (Memoria Distribuida):** Orquestación *Scatter-Reduce* mediante `multiprocessing.Pool` (3 nodos trabajadores aislados).
* **Nivel Micro (Memoria Compartida):** Paralelismo intra-nodo con 4 hilos locales (`threading.Thread`) sincronizados mediante exclusión mutua (`threading.Lock`).

## Estructura del Repositorio

* `ejercicios_bloque1.py`: Pruebas unitarias de validación de conceptos base (sincronización de hilos locales con `Lock` y comunicación distribuida *Scatter-Reduce*).
* `analisis_hibrido.py`: Implementación completa del pipeline híbrido y motor de *benchmarking* comparativo (Secuencial Puro vs. Distribuido Básico vs. Híbrido Óptimo).

## Ejecución Local

Asegúrate de tener Python 3.9 o superior instalado y ejecuta:

```bash
python ejercicios_bloque1.py
python analisis_hibrido.py
```

## Ejecución en Contenedor Docker Efímero (Sin conservar contenedores)

```bash
docker run --rm -v "${PWD}:/app" -w /app python:3.11-slim python ejercicios_bloque1.py
docker run --rm -v "${PWD}:/app" -w /app python:3.11-slim python analisis_hibrido.py
```
