# Componente de fuente para los coordinadores de precios

Se implementó `flows/refresh_purchase_prices.py`, subflujo manual de Prefect que actualiza exclusivamente la fuente de precios. **No se desplegó ni ejecutó contra producción.** Se consultó únicamente la definición y el permiso del SP de réplica para fijar su firma.

El coordinador V2 solicita este refresco antes de cada entrada diaria/manual. Se valida el procedimiento de réplica T055, se ejecuta la extracción de DiarcoP y DiarcoBarrio y se copia su tabla STG completa a PostgreSQL. Se exige evidencia reciente de ambos orígenes; el reemplazo PostgreSQL y el recibo identificado por flow run se confirman juntos. Una caída conserva la tabla previa. El método de refresco del diario existente mantiene su comportamiento predeterminado.

Se usa STG porque el MERGE de la réplica final conserva claves históricas ausentes de SGM. La observación de V2 no debe interpretar esas filas como una extracción nueva. El procedimiento fuente usa DiarcoP para sucursales `<300` y DiarcoBarrio para `>=300`; no escribe precios en esos orígenes.

`prefect-price-source.yaml` es una plantilla sin schedule y con el gate `CNX_PRICE_SOURCE_REFRESH_ENABLED=false`. Requiere instalar/verificar rutas, ODBC, entornos y capacidad del worker DMZ, además de inicializar antes el control central desde V2. No activar sin la entrega compañera V2.

Contrato, preparación de artefactos, gates, perfiles y pasos de activación: `CNX_DIARCO_SYNC_V2/docs/COORDINADORES_PRECIOS.md`. Los horarios acordados siguen siendo salida cada diez minutos y entrada a las **07:15 ART**, además de ejecución bajo demanda. La activación sigue pendiente.

Validación local: 12 pruebas aprobadas y 2 subtests, incluyendo rechazo de firma cambiada, evidencia de ambos orígenes, lectura STG, conservación de la ruta diaria y rollback del reemplazo si falla el recibo. La entrega V2 compañera pasó 309 pruebas.
