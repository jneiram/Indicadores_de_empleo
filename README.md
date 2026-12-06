# Indicadores de empleo

**ETL en Databricks Free Edition que convierte los microdatos de la Encuesta Permanente de Empleo Nacional (EPEN, INEI)
en indicadores anuales de empleo por departamento (2024 y 2025), con su precisión estadística y con contexto económico regional
del BCRP, MINEM y MIDAGRI, listos para un tablero en Power BI.**

> **El problema en una frase:** los microdatos de la EPEN son públicos, pero convertirlos en tasas confiables por departamento
> (con error estándar, regla de publicación y desagregaciones) exige un proceso que hoy se hace a mano; este pipeline lo
> automatiza y lo deja auditable para analistas de políticas laborales, gobiernos regionales y periodistas de datos.

---

## 1. Preguntas que responde

| # | Pregunta | Dónde se responde |
|---|---|---|
| P1 | ¿Qué departamentos tienen la mayor y la menor **tasa de empleo informal** en 2025 y cuáles subieron o bajaron en el ranking frente a 2024? | `bi.vw_ranking_informalidad` |
| P2 | ¿Dónde es mayor la **brecha de género** en la tasa de actividad? | `bi.vw_brecha_genero` |
| P3 | ¿Cómo cambiaron la PET, la PEA y las tasas de actividad, ocupación, inactividad e informalidad entre 2024 y 2025 a nivel nacional? | `bi.vw_empleo_departamental` |
| P4 | ¿Los departamentos con más informalidad tienen menos **afiliados al SPP** y menos **crédito** por ocupado? | `bi.vw_contexto_departamental` |
| P5 | ¿En qué **rama de actividad** es mayor la informalidad en cada departamento? | `bi.vw_empleo_departamental` |

Las consultas están en [sql/preguntas_negocio.sql](sql/preguntas_negocio.sql) y el notebook `05_capa_bi` las ejecuta en cada corrida.
Las respuestas con datos están en la [sección 10](#10-respuestas-con-datos).

## 2. Arquitectura

```mermaid
flowchart LR
  subgraph F[Fuentes]
    A["EPEN · INEI<br/>.zip anual (CSV persona-mes)"]
    B["API BCRP · BCRPData<br/>JSON (sin key)"]
    C["MINEM · Boletín Estadístico Minero<br/>.xlsx mensual"]
    D["MIDAGRI · VBP agropecuario<br/>.xlsx"]
  end
  subgraph DBX["Databricks Free Edition · serverless · Unity Catalog (catálogo indicadores_empleo)"]
    L[("Volumen bronze.landing<br/>archivos tal cual llegaron")]
    BR["bronze<br/>todo texto + linaje"]
    SI["silver<br/>tipos, recodificación,<br/>deduplicación, cuarentena"]
    GO["gold<br/>modelo estrella + marts<br/>(ee, CV, IC 95 %)"]
    QA{"04 · calidad<br/>36 tests"}
    BI["bi<br/>vistas en español<br/>+ CSV en bi.exports"]
    CT[("control<br/>archivos ingeridos (SHA-256)<br/>bitácoras")]
  end
  PBI["Power BI<br/>Indicadores_de_empleo.pbix"]
  A --> L
  C --> L
  D --> L
  B -- "reintentos + timeout;<br/>si falla: respaldo del repo" --> L
  L --> BR --> SI --> GO --> QA -- "solo si pasa" --> BI --> PBI
  BR -.-> CT
  QA -.-> CT
```

Orquestación: un **Workflow de Databricks** (`indicadores_empleo_pipeline`) con seis tareas encadenadas
`00_setup → 01_bronze_ingesta → 02_silver_limpieza → 03_gold_modelo → 04_calidad_datos → 05_capa_bi`.

## 3. Fuentes

| Fuente | Qué aporta | Formato · frecuencia | Cómo llega |
|---|---|---|---|
| **EPEN (INEI)**, microdatos «BD_Publicación Dpto» 2024 y 2025 | Condición de actividad, informalidad y características de ~930 000 registros persona-mes | CSV (132 columnas) · anual | `source/EPEN_<año>_BD_Publicacion_Dpto.zip` (el CSV pesa 118 MB; el zip, 15 MB) |
| **BCRP · BCRPData** | Afiliados activos al SPP, crédito directo y depósitos **por departamento**; inflación, tasa de referencia, tipo de cambio, PBI y empleo formal **nacionales** | API JSON · mensual | `https://estadisticas.bcrp.gob.pe/estadisticas/series/api/...` con respaldo en `data/respaldo/bcrp/` |
| **MINEM · Boletín Estadístico Minero**, Tabla 10 | Empleo directo en minería por departamento y sexo | xlsx · mensual (23 boletines) | `data/externas/minem_bem/` |
| **MIDAGRI · SIEA** | Valor bruto de la producción agropecuaria por departamento | xlsx · mensual | `data/externas/midagri_vbp/DATA_VBP.xlsx` |

**Evaluación de fuentes externas.** De las carpetas disponibles (comercio exterior, manufactura, comercio interno, construcción,
SUNAT, pesca, minería y agro) se eligieron las dos que tienen **grano departamento**, cubren 2024–2025, se relacionan con el empleo
y no duplican al BCRP. Se descartaron: comercio exterior, manufactura, comercio y producción nacional (son nacionales), tejido
empresarial (foto anual sin 2025 completo), INFOBRAS (parcial, sin departamento), SUNAT (duplica una familia del BCRP) y pesca
(concentrada en la costa).

## 4. Capas, tablas y grano

| Capa | Tabla | Una fila es… |
|---|---|---|
| landing | volumen `bronze.landing/{epen,bcrp,externas}` | un archivo tal cual llegó (zip, JSON de la API, xlsx) |
| bronze | `epen_microdatos` (partición `_anio`) | un registro persona-mes del CSV, **todo como texto** |
| bronze | `bcrp_raw` | serie × periodo, valor como texto, con `origen` (api / respaldo) |
| bronze | `minem_bem_empleo` · `midagri_vbp` | una fila de la tabla publicada |
| silver | `epen_personas` (partición `anio`) | una persona-mes del universo PET, tipada y recodificada |
| silver | `epen_cuarentena` · `externas_cuarentena` | un registro rechazado y su motivo |
| silver | `bcrp_mensual` | serie × mes (calendario completo; meses sin dato quedan nulos) |
| silver | `minem_empleo_mensual` · `midagri_vbp_mensual` | departamento × mes (× tipo en el VBP) |
| gold | `fct_empleo_estimaciones` | año × dominio × indicador × categoría, con ee, CV, IC 95 % |
| gold | **`fct_empleo_departamental`** | lo anterior + variación anual, puesto entre 24 departamentos y marca de confiabilidad |
| gold | `fct_contexto_mensual` · `fct_contexto_anual` | serie externa × dominio × mes / año |
| gold | `dim_geografia`, `dim_indicador`, `dim_desagregacion`, `dim_categoria`, `dim_anio`, `dim_mes`, `dim_serie_externa`, `dim_vigencia` | un miembro de la dimensión |
| gold | `mart_ranking_informalidad` · `mart_brecha_genero` · `mart_contexto_departamental` | departamento × año (× indicador) |
| bi | `vw_*` y `bi.exports/*.csv` | contrato de consumo para Power BI |
| control | `archivos_ingeridos` · `bitacora_calidad` · `bitacora_ejecuciones` | un archivo cargado · un test · un paso del pipeline |

**Por qué así:** Delta Lake (formato por defecto de Databricks) da transacciones ACID, `MERGE` y `replaceWhere`, lo que permite
reprocesar un año sin tocar los demás. Lo crudo se conserva en el volumen y en bronze, así que **un error de limpieza se corrige
reprocesando desde bronze, sin volver a llamar a la API ni descargar nada**. Particionar por año calza con la llegada de la EPEN
(un archivo por año) y con el backfill.

## 5. Ingesta: robusta, incremental e idempotente

- **EPEN, MINEM y MIDAGRI:** el archivo aterriza en el volumen, se calcula su **SHA-256** y se compara con
  `control.archivos_ingeridos`. Si ya se cargó con esa huella, **no se vuelve a cargar**; si cambió, se reemplaza solo su
  partición. Correr el Job dos veces el mismo día no duplica nada.
- **Contrato del archivo EPEN** (`config/epen_contrato.json`): 132 columnas esperadas, un mínimo de filas y año coherente.
  Si no se cumple, la tarea falla antes de escribir.
- **API del BCRP** ([src/indicadores_empleo/bcrp.py](src/indicadores_empleo/bcrp.py)): timeout de conexión y lectura,
  **reintentos con espera exponencial** solo ante errores transitorios (429, 5xx, red), validación del contrato (JSON con
  `config` y `periods`, número de series, `periods` no vacío). Si la API no responde o el cómputo serverless no tiene salida a
  internet, el modo `auto` usa el **respaldo versionado** en `data/respaldo/bcrp/` (regenerable con
  `python scripts/descargar_respaldo_bcrp.py`) y registra de dónde salió cada dato. La carga a bronze es un `MERGE` por
  `row_hash`: los periodos nuevos se insertan y los revisados se actualizan.
- **Sin credenciales:** la API del BCRP es pública; dentro de Databricks la autenticación la da el workspace. No hay ninguna
  clave en el repositorio (ver `.env.example`).

## 6. Transformación y modelo

**Indicadores** (definiciones validadas contra lo publicado por el INEI; ver `config/indicadores.json`):

| Indicador | Definición |
|---|---|
| PET | Población de 14 y más años del universo (`OCUP300` 1–4 con factor anual) |
| PEA | Ocupados + desocupados (`OCUP300` 1–2) |
| Tasa de actividad | PEA / PET × 100 |
| Tasa de ocupación | Ocupados / PEA × 100 (convención EPEN) |
| Tasa de inactividad | Inactivos (`OCUP300` 3–4) / PET × 100 = 100 − tasa de actividad |
| Tasa de empleo informal | Ocupados con `Informal_P` = 1 / ocupados × 100 |

**Desagregaciones:** total, sexo, grupo de edad (14–24, 25–44, 45+), nivel educativo (Primaria 1/, Secundaria, Superior) y
área (urbana, rural) para los seis indicadores; además, para la informalidad, categoría de ocupación, tamaño de empresa y rama
de actividad. **Dominios:** Nacional, 23 departamentos, Lima Metropolitana y Callao, Lima región (25 publicados) y Lima con
Callao (unidad del mapa y de las fuentes externas).

**Precisión.** Cada celda lleva su error estándar por **linealización de Taylor** con el diseño muestral (estrato =
departamento, UPM = conglomerado), su CV y su intervalo de confianza al 95 %
([src/indicadores_empleo/estimacion.py](src/indicadores_empleo/estimacion.py)). Regla de publicación: menos de 30 casos o
CV > 30 % → **suprimido (—)**; CV > 15 % → **referencial (†)**.

**Contexto externo.** Las tres fuentes se llevan a los mismos dominios que la EPEN (Callao se suma a Lima, `00` = Nacional) y
se anualizan con la regla de cada serie: promedio (afiliados, empleo minero), cierre (saldos de crédito y depósitos, inflación
a 12 meses) o suma (VBP).

## 7. Calidad de datos

`04_calidad_datos` corre **36 tests** dentro del Job; los de severidad *error* detienen el pipeline **antes de publicar la capa
BI** y Databricks envía un correo. Todo queda en `control.bitacora_calidad`.

| Tipo | Ejemplos |
|---|---|
| unique / not_null | `(anio, mes, llave_panel)` único en silver; `(anio, dominio, indicador, categoría)` único en gold |
| accepted_values | dominios publicados, `OCUP300` ∈ {1,2,3,4}, confiabilidad ∈ {confiable, referencial, suprimido} |
| relationships | hecho → dimensiones de geografía, indicador, categoría y año; contexto → serie y geografía |
| rangos | tasas en [0, 100], CV en [0, 200], edad ≥ 14, factor > 0 |
| identidades | actividad + inactividad = 100; PEA ≤ PET; Nacional = suma de los 25 dominios; Lima = Lima Metropolitana + Lima región |
| referencia independiente | estimaciones 2025 contra `config/referencia_control_2025.csv` (DuckDB sobre el CSV del INEI): ±0,005 pp, ±10 personas, ±0,02 de CV |
| volumen y frescura | ≥ 200 000 personas por año; cuarentena ≤ 0,5 %; 26 series por familia del BCRP; ≥ 10 meses con dato en el último año |
| cuadre de fuentes | MINEM: suma de departamentos = fila TOTAL del boletín; MIDAGRI: VBP anual = total de control |

Además, `tests/` tiene **71 pruebas unitarias** (pytest) del parseo del BCRP, los lectores de Excel, los parámetros, el respaldo y la lectura del SQL de preguntas.

### Problemas encontrados en las fuentes y cómo se resolvieron

| Fuente | Problema | Solución |
|---|---|---|
| EPEN | Códigos con ceros a la izquierda (`CONGLOMERADO` de 5 o 7 caracteres) y `LLAVE_PANEL` de hasta 22 dígitos (desborda BIGINT) | Bronze lee todo como texto; silver castea solo lo numérico |
| EPEN | `FAC300_ANUAL` vacío en 174 000 filas por año (no residentes, menores de 14, sobremuestra) | Universo explícito: `OCUP300` 1–4 **y** factor no nulo; lo demás no es error, queda fuera |
| EPEN | `Informal_P` viene lleno también para algunos no ocupados | Informal = ocupado **y** `Informal_P` = 1 |
| EPEN | No hay Callao (07): está dentro de Lima (15) con `DIVISION_LIMA` | Dominios `15_1`, `15_2` y `15`; las fuentes externas suman 07 a 15 |
| EPEN | `C309_COD` (CIIU) perdió el cero inicial en las divisiones 01–09 | `LPAD(C309_COD, 4, '0')` antes de tomar la división |
| EPEN | El CSV pesa 118 MB (GitHub no acepta más de 100 MB) | Se versiona el `.zip` oficial (15 MB) y se descomprime en el volumen |
| BCRP | La API **no devuelve las series en el orden pedido** | Cada serie se identifica por el departamento en su nombre (test `test_a_filas_mapea_por_nombre_no_por_posicion`) |
| BCRP | `n.d.`, meses omitidos, `Set`/`Sep`, código inválido devuelve HTML con HTTP 200 | Parseo tolerante, calendario completo con `disponible = false`, validación de contrato |
| MINEM | El mes no está en el nombre del archivo (el de diciembre de 2023 se llama «…2024…»); las filas vienen ordenadas por tamaño; hay notas al pie («3», «8») como filas | Mes leído de la celda F4; se lee hasta la fila TOTAL; las etiquetas que no son departamento van a cuarentena; test de cuadre con el TOTAL |
| MINEM | No hay boletín de octubre de 2025 | Promedio anual sobre los meses publicados, con `n_meses` y `es_parcial` |
| MIDAGRI | Mes en texto (`SETIEMBRE`/`SEPTIEMBRE`); sub-registros repetidos por producto | Mapa de meses; se suman (no se deduplican), como lo hace el MIDAGRI |

## 8. Orquestación

Workflow `indicadores_empleo_pipeline` (lo crea [notebooks/99_desplegar_job.py](notebooks/99_desplegar_job.py) o el bundle
[databricks.yml](databricks.yml)):

- **Dependencias:** seis tareas en cadena; si una falla, las siguientes no corren.
- **Reintentos:** 3 en la ingesta, 1 en las demás, con 2 minutos de espera; timeout por tarea y por Job.
- **Programación:** el día 20 de cada mes a las 07:00 (America/Lima): el BCRP publica sus series regionales con rezago mensual;
  la EPEN es anual y la ingesta incremental la detecta sola cuando llega el archivo nuevo.
- **Parámetros:** `catalog`, `anios`, `modo_origen` (auto/api/respaldo), `bcrp_inicio`, `bcrp_fin`, `run_id`.
  **Backfill:** *Run now with different parameters* con, por ejemplo, `anios=2024`.
- **Alertas:** correo al dueño del Job si falla cualquier tarea (incluida la suite de calidad).

## 9. Cómo levantarlo

### En Databricks Free Edition (recomendado)
1. Cree una cuenta en [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. **Workspace → Create → Git folder** con la URL de este repositorio (público, no requiere credenciales).
3. Abra `notebooks/99_desplegar_job` y ejecútelo (*Run all*). Crea el Job; con el widget `ejecutar_ahora = si` también lo corre.
   Alternativa sin Job: ejecutar los notebooks `00` → `05` en orden.
4. Revise los resultados en **Catalog → indicadores_empleo** y los CSV en el volumen `indicadores_empleo.bi.exports`.

> Si su workspace no permite crear catálogos, use el parámetro `catalog=workspace`.

### Por línea de comandos (opcional)
```bash
databricks auth login --host https://<su-workspace>.cloud.databricks.com
databricks bundle deploy && databricks bundle run indicadores_empleo_pipeline
```

### Pruebas locales (Python 3.12)
```bash
python -m venv .venv && .venv\Scripts\activate      # en Linux/Mac: source .venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest                                     # 71 pruebas, sin Spark ni red
python scripts/descargar_respaldo_bcrp.py 2024-1 2025-12   # (opcional) regenerar el respaldo del BCRP
```

## 10. Respuestas con datos

Resultados de la ejecución del Job `indicadores_empleo_pipeline` en Databricks Free Edition (diciembre de 2026): las 6 tareas
terminaron bien, la suite de calidad dio **36 pasan · 0 avisos · 0 errores**, el BCRP se leyó de la **API** (no del respaldo)
y la capa BI exportó 14 CSV (9 765 filas; 4 146 celdas de indicadores). Las cifras son estimaciones puntuales de la muestra;
las variaciones no llevan prueba de significancia, salvo la brecha de género (aproximada).

**P1. Informalidad por departamento (2025).** La tasa de empleo informal va de **88,6 % en Cajamarca** a **57,0 % en Lima
(con Callao)**. Puno (88,0 %), Apurímac (86,7 %), Amazonas (86,4 %) y Huancavelica (85,6 %) completan los cinco primeros.
Frente a 2024, Cajamarca sube dos puestos (+1,6 pp) hasta el primero; Junín es el que más baja (−2,2 pp, tres puestos),
junto con Madre de Dios (−2,4 pp) y Lima (−2,1 pp). Ninguna de las 24 celdas es referencial ni se suprime.

**P2. Brecha de género en la tasa de actividad (2025).** En los 10 departamentos con mayor brecha, la participación de las
mujeres está entre 18 y 22 pp por debajo de la de los hombres: Ucayali (−22,2 pp), Tumbes (−21,7), Amazonas (−20,7), Pasco
(−20,5) y Piura (−19,7). En todos ellos la brecha es mayor que su margen de error aproximado al 95 %.

**P3. Cambio nacional 2024 → 2025.**

| Indicador | 2024 | 2025 | Variación | CV 2025 |
|---|---:|---:|---:|---:|
| PET (personas) | 26 276 644 | 26 601 316 | +1,24 % | 0,71 % |
| PEA (personas) | 18 344 229 | 18 477 203 | +0,72 % | 0,81 % |
| Tasa de actividad | 69,81 % | 69,46 % | −0,35 pp | 0,26 % |
| Tasa de ocupación | 94,43 % | 95,12 % | +0,69 pp | 0,10 % |
| Tasa de inactividad | 30,19 % | 30,54 % | +0,35 pp | 0,60 % |
| Tasa de empleo informal | 70,95 % | 70,16 % | −0,79 pp | 0,44 % |

**P4. Informalidad y formalización previsional.** La asociación es fuerte y negativa: la correlación de Pearson entre la tasa
de informalidad y los afiliados al SPP por cada 100 ocupados es **−0,93 (2024) y −0,92 (2025)**; con el crédito por ocupado
es −0,67 y −0,68. Cajamarca tiene 34 afiliados al SPP por cada 100 ocupados y unos S/ 7 600 de crédito por ocupado; Lima,
77 afiliados y S/ 49 600. Es una asociación entre 24 departamentos, no una relación causal.

**P5. Rama con mayor informalidad (2025).** En 23 de los 24 departamentos es **agricultura, pesca y minería** (de 99,8 % en
Amazonas a 77,7 % en Moquegua). La excepción es Ica, donde la rama más informal es la **construcción** (86,4 %).

## 11. Power BI

`powerbi/Indicadores_de_empleo.pbix` reproduce el tablero de análisis de referencia sobre los CSV de la capa BI. El
proyecto fuente, versionable, está en `powerbi/` en formato PBIP (modelo en TMDL y reporte en PBIR).

| Página | Qué responde | Visuales |
|---|---|---|
| Panel General | ¿Dónde está el departamento en foco frente a los demás? | 4 tarjetas, mapa coroplético, ranking con cambio de puesto (▲/▼), matriz resumen |
| Desagregaciones | ¿Cómo varía el indicador por sexo, edad, educación, rama…? | columnas por categoría, tabla con CV e IC 95 %, 2024 frente a 2025, matriz categoría × año |
| Departamentos | ¿Qué departamentos están altos y subiendo? | dispersión nivel × variación, mapa de calor, foco frente a la mediana, ficha completa |
| Contexto externo | ¿Qué contexto económico acompaña a la informalidad? | serie mensual del BCRP, barras de la serie departamental, informalidad × afiliados SPP |
| Ficha (tooltip) | Cifras del departamento al pasar el cursor | valor, variación, casos, CV e IC 95 % |

- **Filtros sincronizados** (selección única): año, indicador, departamento en foco, desagregación, categoría y medida
  (valor, variación anual o CV). El departamento en foco se resalta en carmín en el mapa, el ranking y las dispersiones.
- **Reglas de publicación visibles**: «—» no publicable (n < 30 o CV > 30 %) y «†» referencial (CV > 15 %); la precisión
  (CV e IC 95 %) acompaña a cada cifra.
- **Modelo**: 16 tablas en estrella (hecho `Empleo` + dimensiones; `Foco` y `Medida` son selectores desconectados) y 64
  medidas DAX organizadas por carpetas.
- **Origen de datos**: el parámetro de Power Query `RutaDatos` apunta por defecto a `data/bi/` de este repositorio en
  GitHub (acceso anónimo, sin claves). Para trabajar sin conexión, cambie `RutaDatos` (Transformar datos › Parámetros) por
  la carpeta local `data\bi\` de su clon, terminada en barra invertida, y actualice.
- **Abrir**: `Indicadores_de_empleo.pbix` en Power BI Desktop, o `Indicadores_de_empleo.pbip` para editar el proyecto
  fuente. No lleva logotipo ni rótulo institucional: son estimaciones propias, no una publicación oficial del INEI.

## 12. Estructura del repositorio

```
├── config/            catálogos del negocio (geografía, indicadores, desagregaciones, series BCRP, contrato EPEN, referencia)
├── data/
│   ├── externas/      MINEM (23 boletines) y MIDAGRI (VBP)
│   └── respaldo/bcrp/ respuestas de la API del BCRP (plan B sin internet)
├── notebooks/         00_setup · 01_bronze · 02_silver · 03_gold · 04_calidad · 05_capa_bi · 99_desplegar_job
├── resources/         definición del Job para el bundle
├── scripts/           regeneración del respaldo del BCRP
├── source/            .zip anuales de la EPEN (INEI)
├── sql/               preguntas de negocio
├── src/indicadores_empleo/  bcrp · externas · estimacion · calidad · entorno · utilidades
├── tests/             pruebas unitarias (pytest)
├── powerbi/           tablero (.pbix y proyecto PBIP)
├── databricks.yml     bundle de Databricks
└── pyproject.toml · requirements*.txt
```

## 13. Decisiones y lecciones aprendidas

- **El cómputo serverless no admite `.cache()`.** El estimador recalculaba el agregado por UPM una vez por indicador; se
  resolvió materializándolo en una tabla Delta temporal.
- **Spark no distingue mayúsculas en los nombres de columna.** El primer despliegue de gold falló con `AMBIGUOUS_REFERENCE`
  porque el total por UPM (`y_es_pet`) y el total de la celda (`Y_es_pet`) eran, para Spark, la misma columna en el join.
  Se renombraron a `tot_y_*` / `tot_n_*`; la prueba local con pandas/DuckDB no lo detectaba.
- **Ninguna fuente se confía a ciegas:** el orden de series del BCRP, la fecha del BEM y el tamaño del CSV de la EPEN rompieron
  supuestos razonables. Cada uno quedó cubierto por un test.
- **Validar contra una referencia independiente** (DuckDB, fuera de Spark) fue lo que dio confianza en el estimador de varianza.
- **Plan B sin internet:** el respaldo del BCRP y los CSV de la capa BI permiten la demo aunque falle la conexión.
- Qué haríamos distinto: conectar Power BI directamente al SQL Warehouse y agregar los boletines trimestrales del INEI como
  segunda referencia.

## 14. Datos y créditos

Datos públicos de INEI (EPEN), BCRP (BCRPData), MINEM (Boletín Estadístico Minero) y MIDAGRI (SIEA). Este proyecto es un
trabajo académico (IDD-Tecsup) y **no es una publicación oficial** de ninguna de esas instituciones; las cifras derivadas son
estimaciones propias a partir de los microdatos públicos.
