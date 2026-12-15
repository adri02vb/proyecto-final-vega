# Proyecto Final · Módulo 4: Gestión y Gobernanza de Datos con Unity Catalog

**Pipeline medallón completo con ingesta incremental, calidad de datos, gobernanza, orquestación, CI/CD y observabilidad sobre Databricks Free Edition.**

* Adriana Vega Barrantes
* **Universidad:** Universidad Latina de Costa Rica · Técnicatura en Ingeniería de Datos con Databricks
* **Profesor:** Andrés Calvo Vargas
* **Workspace:** Databricks Free Edition (serverless, Spark 4.2.0)

---

## 1. Pregunta de negocio

> ¿Qué franquicias y países de la panadería generan más ingresos, transacciones, clientes únicos y ticket promedio?

Respuesta (tabla `gold_vega.ventas_por_franquicia`, 48 franquicias): **Baked Bliss** (ITALY, tamaño XL) lidera con USD 6,642.00 en 63 transacciones (ticket promedio USD 105.43), seguida de **Sweet Sinsations** (SWEDEN, USD 4,512.00) y **The Crumbly Nook** (AUSTRALIA, USD 2,790.00).

## 2. Fuente de datos y condiciones de uso

* **Dataset:** `samples.bakehouse` — dataset público de ejemplo de Databricks con datos ficticios de una franquicia de panadería (ventas, franquicias, clientes, proveedores, reseñas).
* **Licencia/uso:** es un dataset de muestra incluido en Databricks para fines educativos y de demostración; su uso en este proyecto académico es el previsto. No contiene datos personales reales (los correos son del dominio `example.net`/`example.com`).
* **Tablas usadas:** `sales_transactions` (3,333 filas), `sales_customers` (300), `sales_franchises` (48). Llaves verificadas: `transactionID` único; JOIN del 100% por `customerID` y `franchiseID`.
* El dataset **no se usa directamente** como fuente del pipeline: se descarga a archivos JSON en un volume y de ahí se ingiere incrementalmente (ver diagrama).

## 3. Arquitectura

```mermaid
flowchart LR
    A["samples.bakehouse<br/>sales_transactions"] -->|"07_preparacion_datos<br/>pmod(transactionID,2)"| B["Volume landing<br/>lote_1 (1.667) · lote_2 (1.666)<br/>JSON"]
    D1["dimensiones JSON<br/>clientes · franquicias"] --> C2[("bronze.clientes_raw · franquicias_raw")]
    B -->|"Auto Loader cloudFiles<br/>01_bronze · trigger availableNow"| C[("bronze.ventas_raw<br/>3.333 filas<br/>CLUSTER BY transactionID")]
    C -->|"02_silver · tipos, nulos,<br/>dedup row_number, JOINs"| S[("silver.ventas · clientes · franquicias<br/>row filter · masks · tags")]
    C2 --> S
    S -->|"03_gold · GROUP BY franquicia<br/>CHECK + NOT NULL"| G[("gold.ventas_por_franquicia<br/>48 franquicias")]
    G --> V[("control.validaciones<br/>25 comprobaciones")]
    subgraph GOB["04_gobernanza · permisos mínimos, row filter, masks, tags"]
    end
    subgraph JOB["Lakeflow Job diario 6 a.m.<br/>bronze → silver → gold → gobernanza<br/>reintentos + disparador"]
    end
```

**Unity Catalog:** catálogo `proyecto_final_vega` con un esquema por capa: `bronze_vega`, `silver_vega`, `gold_vega`, `gobernanza_vega` (funciones y tabla de mapeo) y `control_vega` (validaciones). Volume de aterrizaje: `bronze_vega.landing`.

| Capa | Tabla | Filas | Contenido |
| --- | --- | --- | --- |
| Bronze | `ventas_raw` | 3,333 | JSON crudo + `archivo_origen`, `lote`, `fecha_ingesta` |
| Bronze | `clientes_raw` | 300 | dimensión clientes |
| Bronze | `franquicias_raw` | 48 | dimensión franquicias |
| Silver | `ventas` | 3,333 | tipos correctos, dedup por `transactionID`, JOIN con dimensiones |
| Silver | `clientes` · `franquicias` | 300 · 48 | dimensiones limpias (email enmascarado) |
| Gold | `ventas_por_franquicia` | 48 | agregados por franquicia con CHECK y NOT NULL |
| Control | `validaciones` | 25 por corrida | matriz PASS/FAIL/BLOCKED |

## 4. Componentes del proyecto

| Componente | Sección del examen | Dónde está |
| --- | --- | --- |
| V1 · Bronze incremental | Columna vertebral | `01_bronze` |
| V2 · Silver limpia | Columna vertebral | `02_silver` |
| C1 · Gold y calidad | Sección 3 | `03_gold` |
| C2 · Orquestación | Sección 4 | `08_orquestacion` + job `pf_vega_orquestacion_medallon` (UI de Jobs) |
| C3 · Gobernanza | Sección 7 | `04_gobernanza` |
| C4 · CI/CD | Sección 5 | GitHub (rama `feature/proyecto-final-vega` → PR a `main`) + `databricks.yml` |
| C5 · Observabilidad y optimización | Secciones 6 y 7 | `05_observabilidad` |
| Validaciones (25 comprobaciones) | — | `06_validaciones` |
| Guía de la presentación (20 min) | — | `09_presentacion` |

### Columna vertebral

* **V1 · Bronze incremental (Auto Loader):** ingesta desde el volume con `cloudFiles` + `schemaLocation` (checkpoint), `trigger(availableNow=True)`, `pathGlobFilter`, columna `archivo_origen` (`_metadata.file_path`) y `lote` por fila. Dos lotes ingeridos en dos pasadas (evidencia de conteo por lote: 1,667 + 1,666 = 3,333) y una re-ingesta que no agrega filas (idempotencia). Detalle del incidente de aprendizaje: un lote reescrito hizo que Auto Loader lo re-ingiriera; se corrigió (DROP + limpieza de checkpoint + re-ingesta limpia) y quedó documentado en `01_bronze`.
* **V2 · Silver limpia:** `CAST` a `DECIMAL(10,2)` y `TIMESTAMP`, regla de nulos `coalesce(upper(trim(x)),'DESCONOCIDO')` (descartando filas sin llave), deduplicación por `row_number()` sobre `transactionID`, dos `LEFT JOIN` con las dimensiones, y métricas antes/después (perfilado bronze vs silver) + 5 asserts en el notebook.

### Cinco componentes

* **C1 · Gold y calidad:** tabla `ventas_por_franquicia` con `franchiseID NOT NULL`, `CHECK venta_no_negativa (venta_total >= 0)` y `CHECK transacciones_positivas (transacciones > 0)` aplicados por Databricks, prueba negativa con error literal de fila rechazada (`DELTA_VIOLATE_CONSTRAINT_WITH_VALUES`, SQLSTATE 23001) y verificación de que la tabla quedó intacta.
* **C2 · Orquestación:** job de Lakeflow `pf_vega_orquestacion_medallon` con 4 tareas (bronze → silver → gold → gobernanza), dependencias, reintentos (silver 2, gold 2, gobernanza 1), disparador diario 6 a.m. (America/Costa_Rica) y corridas reales exitosas (`687383406728881` y `480786126643565`, SUCCEEDED).
* **C3 · Gobernanza:** esquemas por capa, mínimo privilegio para el service principal lector (`USE CATALOG` + `USE SCHEMA` + `SELECT`, evidencia con `SHOW GRANTS`), row filter sobre `silver.ventas` por país con tabla de mapeo `gobernanza_vega.mapa_paises` y función `filtrar_pais`, column masks (`mask_email`, `mask_tarjeta`), y tags `clasificacion=pii` en `cardNumber` y `email_address`.
* **C4 · CI/CD:** repositorio en GitHub, carpeta Git en el workspace, rama de trabajo `feature/proyecto-final-vega` integrada a `main` por Pull Request, y `databricks.yml` con targets `dev`/`prod`. Detalles en la sección 6.
* **C5 · Observabilidad:** consultas a `system.access.audit`, `system.access.table_lineage` y `system.lakeflow.job_run_timeline` con resultados reales del proyecto; Liquid Clustering (`CLUSTER BY (transactionID)`) + `OPTIMIZE` sobre la tabla más grande (`bronze.ventas_raw`) con evidencia en `DESCRIBE DETAIL` (clusteringColumns) y `DESCRIBE HISTORY` (operaciones OPTIMIZE/CLUSTER BY y las dos pasadas STREAMING UPDATE de la ingesta).

## 5. Validaciones

El notebook `06_validaciones` ejecuta **25 comprobaciones** reales (infraestructura, bronze, silver, gold, gobernanza, orquestación y observabilidad) con estados PASS/FAIL/BLOCKED, y guarda cada corrida en la tabla Delta `control_vega.validaciones`. Última corrida: **25/25 PASS**.

## 6. CI/CD y estructura del repositorio

**Repositorio:** https://github.com/adri02vb/proyecto-final-vega

Flujo de trabajo: rama `feature/proyecto-final-vega` → Pull Request → `main`; el job se despliega como código con `databricks bundle deploy --target dev|prod`.

```
M4-proyecto-final-vega/
├── 00_config.ipynb          # variables del proyecto
├── 01_bronze.ipynb           # V1 · ingesta incremental Auto Loader
├── 02_silver.ipynb           # V2 · limpieza, dedup, JOINs
├── 03_gold.ipynb             # C1 · agregados + restricciones de calidad
├── 04_gobernanza.ipynb       # C3 · permisos, row filter, masks, tags
├── 05_observabilidad.ipynb   # C5 · system tables + clustering/OPTIMIZE
├── 06_validaciones.ipynb     # matriz de 25 comprobaciones
├── 07_preparacion_datos.ipynb # descarga a volume y lotes
├── 08_orquestacion.ipynb     # C2 · job bronze→silver→gold→gobernanza
├── 09_presentacion.ipynb     # guía de la presentación (20 min)
├── databricks.yml            # bundle con targets dev/prod
├── requirements.txt
└── .gitignore
```

Flujo de CI/CD: rama `feature/proyecto-final-vega` → Pull Request → `main`. El bundle (`databricks.yml`) define el job de orquestación como código para poder validarlo (`bundle validate`) y desplegarlo (`bundle deploy`) en los entornos `dev` y `prod`.

## 7. Código reutilizado de laboratorios anteriores

* **Laboratorio 2 (transformaciones silver):** patrón `CAST` + `coalesce(upper(trim(...)))`, deduplicación con `row_number()` particionado por llave.
* **Laboratorio 3 (gobernanza):** patrón de row filter con `EXISTS` + `is_member`, column masks de email y tarjeta, tags en columnas sensibles, otorgamiento de permisos mínimos a service principals.
* **Laboratorio 4 (jobs y reintentos):** estructura de job con tareas dependientes y `max_retries`, creación vía API.
* **Notebooks base del profesor (M4):** estructura PASO/Objetivo/Explicación/Validación de los seis notebooks guía, adaptada con nombres propios del proyecto.

Todo el código reutilizado está citado en la celda de introducción de cada notebook.

## 8. Limitaciones de Databricks Free Edition (documentadas)

* Sin políticas ABAC (`CREATE POLICY` no está disponible) ni `DENY`.
* `SHOW GRANTS` como owner no lista los permisos propios (0 filas); se documentó con el service principal lector.
* Las MV no se crean desde notebook en serverless; no se usaron en el proyecto.
* Los service principals se referencian por **application ID** en los `GRANT` (por nombre falla con `PRINCIPAL_DOES_NOT_EXIST`).
* Las tablas de sistema llegan con minutos de atraso (documentado en `05_observabilidad`).

## 9. Cómo reproducir
1. Workspace Databricks Free Edition con Unity Catalog habilitado.
2. Ejecutar `00_config` (crea catálogo, esquemas y volume), luego `07_preparacion_datos` (lote 1), `01_bronze` (pasada 1), regresar el lote 2 (`07`, widget `lote=2`), `01_bronze` (pasada 2).
3. Ejecutar `02_silver`, `03_gold`, `04_gobernanza`, `05_observabilidad`, `06_validaciones`.
4. Crear/lanzar el job de `08_orquestacion` (o desplegar el bundle con `databricks bundle deploy`).

---

*Proyecto académico · Módulo 4 · Diciembre 2026.*