# Componente de fuente para los coordinadores de precios

Se implementó `flows/refresh_purchase_prices.py`, subflujo manual de Prefect que actualiza exclusivamente la fuente de precios. El 16/12 se desplegó en Windows DMZ usando el worker existente y un runtime Python aislado; el parche de caché separada quedó instalado y los refrescos completaron. V2 publicó manualmente 68 versiones nuevas y verificó el control compartido. Los deployments conservan escrituras persistentes cerradas y horarios inactivos. Para retomar desde otra terminal, leer [continuidad del cierre](CONTINUIDAD_PRECIOS_20261216.md) y el cierre operativo V2 allí enlazado.

El coordinador V2 solicita este refresco antes de cada entrada diaria/manual. Se valida el procedimiento de réplica T055, se ejecuta la extracción de DiarcoP y DiarcoBarrio y se copia su tabla STG completa a **price_snapshot.t055_articulos_condcompra_costos**. Se exige evidencia reciente de ambos orígenes; el reemplazo PostgreSQL y el recibo identificado por flow run se confirman juntos. Una caída conserva la tabla previa. El diario existente mantiene su comportamiento predeterminado y su caché **src.t055_articulos_condcompra_costos**.

Se usa STG porque el MERGE de la réplica final conserva claves históricas ausentes de SGM. La observación de V2 no debe interpretar esas filas como una extracción nueva. El procedimiento fuente usa DiarcoP para sucursales `<300` y DiarcoBarrio para `>=300`; no escribe precios en esos orígenes.

`prefect-price-source.yaml` es una plantilla sin schedule y con el gate `CNX_PRICE_SOURCE_REFRESH_ENABLED=false`. Requiere instalar/verificar rutas, ODBC, entornos y capacidad del worker DMZ, además de inicializar antes el control central desde V2. No activar sin la entrega compañera V2.

El esquema de precios se prepara con `scripts/initialize_price_snapshot.py --env-file <ENV_ETL> --apply`. Crea una tabla propia, índice único y vistas de los tres maestros SRC; concede lectura al propietario del control V2. El coordinador selecciona este esquema mediante CNX_SYNC_SOURCE_SCHEMA=price_snapshot en su configuración privada y variables de los deployments.

La primera prueba productiva se detuvo antes de reemplazar SRC: comparaba 1.658.778 filas actuales con 3.371.157 de caché histórica. Se verificaron General=845.478 y Barrio=813.300 tanto en STG como en los dos orígenes vivos. La réplica conserva 1.718.031 claves históricas ausentes de STG. La corrección compara volúmenes de la misma instantánea, también por origen, y exige copia completa de la evidencia. Conserva el mínimo de un millón y la tolerancia del 20%; no aplica una excepción ni borra datos del SRC compartido.

Contrato, preparación de artefactos, gates, perfiles y pasos de activación: `CNX_DIARCO_SYNC_V2/docs/COORDINADORES_PRECIOS.md`. Los horarios acordados siguen siendo salida cada diez minutos y entrada a las **07:15 ART**, además de ejecución bajo demanda. La activación sigue pendiente.

Validación local: 31 pruebas aprobadas y 2 subtests, incluyendo rechazo de firma cambiada, evidencia de ambos orígenes, lectura STG, conservación de la ruta diaria, control de volumen por origen, instalación protegida y rollback del reemplazo si falla el recibo. V2 pasó 315 pruebas. El instalador de parche verifica los hashes de todos los archivos de base antes de modificar cualquiera; no requiere Git en el servidor.
