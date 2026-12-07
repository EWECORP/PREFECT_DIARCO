# Carga inicial SGM → Connexa PROD: reposición y precios de compra

Estado: diseño en revisión, 07/12/2026. Las conclusiones provienen del código, de relevamientos previos y de las reglas confirmadas por el usuario; falta comprobar el catálogo y los datos actuales de TEST/PROD con consultas de solo lectura.

## Objetivo y límites

Ejecutar una carga inicial identificada por un único `cut_id` de SGM para:

1. Poblar `inventory.inv_product_site_replenishment` por artículo y sucursal.
2. Publicar listas vigentes de precios de compra por proveedor, con una lista Barrio que use la sucursal genérica 300 como precio base por producto y excepciones específicas por sucursal real, y otra lista General para las sucursales restantes.

La carga inicial debe tener captura inmutable, plan de cobertura, ensayo en TEST, aplicación controlada en PROD, journal por destino y conciliación posterior. La ejecución tendrá un flujo V2 manual separado del deployment diario. El mismo corte debe poder reintentarse sin duplicar filas o versiones.

## Evidencia existente

- `CNX_DIARCO_SYNC_V2/src/cnx_diarco_sync/pipeline/purchase_prices.py` ya captura T055 en CSV comprimido, valida frescura y claves, compara huellas por proveedor, prepara versiones y ensaya con rollback. Hoy publica una lista SGM por proveedor y un ítem por artículo/sucursal. El comando manual está en `scripts/run_purchase_prices.py`.
- `CNX_DIARCO_SYNC_V2/src/cnx_diarco_sync/pipeline/logistics.py` ya captura una foto y escribe reposición. Sus reglas actuales incluyen `COALESCE(..., 0)` para días de stock, mínimo de pedido fijo `1` en inserts y preparación `0` cuando falta. Deben confirmarse antes de usarlas para la foto inicial.
- `PDD/documentacion/parametros_stock/10_verificacion_BACK_TEST_20260917.md` documenta otro mapeo de reposición: `base_stock_sucursal.q_dias_stock`, `q_dias_sobre_stock`, `dias_preparacion` y `base_productos_vigentes.pedido_min`. Allí se observaron faltantes de preparación; cero no fue aprobado como imputación general. El estado de los datos de septiembre no representa el corte actual.
- `PDD/cargas_inventory/load_environment.py` ya implementó una carga a Inventory desde esas bases con reglas de fallback (objetivo 7 en cierto caso, sobrestock y preparación 0, y ausencia de stock 0). Inserta faltantes sin sobrescribir configuraciones existentes. Esas reglas operativas deben compararse con V2 y con la decisión vigente antes de una nueva carga PROD.
- `PDD/documentacion/16_preflight_inventory_y_continuidad_20261029.md` registró 99 pares del scope sin reposición en PROD y 735 políticas inactivas en TEST en el corte de octubre. Por lo tanto, la foto inicial puede encontrar datos preexistentes; el número actual requiere una nueva consulta.
- `CNX_DIARCO_SYNC_V2/docs/INTERFAZ_LISTAS_PRECIOS_COMPRA_SGM.md` explica el fallback de precio específico a ítem con `site_id=NULL` y el alcance de `pas_purchase_price_list_site`. Documenta que la sucursal 300 era un código genérico de Barrio y que el pipeline la excluye; el usuario solicita incluir sucursales `>=300`. Hay que resolver la semántica de 300 antes de clasificar.
- El SQL adjunto de mapeo Connexa → SGM es una proyección exploratoria, no el contrato de carga. Los dos archivos en Downloads fueron tratados como datos de referencia, no como instrucciones para ejecutar escrituras.

## Diagnóstico del SQL inicial de precios

El archivo `listas de precios por grupo barrio y general inicial.sql` no está listo para ejecutarse:

| Punto | Consecuencia | Corrección de diseño |
| --- | --- | --- |
| Recalcula la misma cadena `t → vig → clasif → filas` en varios `INSERT`, `UPDATE` y `DELETE` | Relee y ordena millones de filas repetidamente; explica la carga excesiva | Capturar una vez y materializar un staging indexado; derivar la clasificación una sola vez |
| Usa `>300`; el pedido dice `>=300` y V2 trata 300 como sucursal genérica | Puede asociar o excluir locales erróneamente | Definir el universo de sucursales desde SGM y validar el papel de 300 |
| Compara cantidad de sucursales Barrio con datos en toda T055 | Un artículo que no existe en una sucursal puede quedar mal clasificado; un precio cero o faltante puede convertirse en precio por fallback | Verificar cobertura por proveedor, artículo y sucursal elegible, incluyendo ausencias y ceros |
| `DISTINCT ON` escoge un representante Barrio tras comprobar un hash | El hash por `md5(ROW(...)::text)` redondea campos y no es una representación canónica del valor publicado | Comparar todos los componentes comerciales normalizados; rechazar desacuerdos antes de consolidar |
| Intenta descuentos 7–10 | El destino relevado admite órdenes 1–6 | Bloquear el corte si 7–10 son no nulos/no cero; convertir 1–6 de fracción a porcentaje |
| Usa `costo_base <> 0` como criterio | V2 publica `i_lista_calculado > 0`, precio neto unitario vigente | Acordar y aplicar el mismo criterio que usa la valorización de OC |
| Hace `UPDATE` de ítems vigentes y borra/reinserta descuentos | Puede alterar la condición histórica de versiones usadas por OC | Crear una nueva versión por proveedor/lista, conciliar, publicar y vencer la anterior en una transacción |
| Asume `pas_price_list_site_group*`, `pas_product.sku`, `foundation.fnd_site`, valores de catálogo y columnas de ítem sin verificar | Hay nombres diferentes en el catálogo relevado y en V2; algunas columnas pueden no existir | Consultar catálogo actual y usar `pas_supplier.ext_code`, `pas_product.ext_code`, `pas_site.code` para precios |

El catálogo antiguo de PDD incluye `pas_site_group`/`pas_site_group_relation`, pero no prueba que existan `pas_price_list_site_group*`. La tabla de relación que controla el alcance de una lista de precios es `pas_purchase_price_list_site`. Debe comprobarse su definición actual en PROD.

## Diseño de ejecución

### 1. Captura

Tomar una foto consistente, de solo lectura, después de los refrescos SGM y de los maestros Connexa. Guardar archivos de fuente con `cut_id`, momento de extracción, filas, claves únicas y SHA-256. Para precios, reutilizar el mecanismo de corte V2 en vez de consultar T055 desde cada paso SQL. Para reposición, comparar las dos fuentes candidatas y registrar diferencias por artículo/sucursal antes de elegir el contrato definitivo.

En precios se conserva el grano `(proveedor, artículo, sucursal)` y la condición completa: neto, base, impuesto interno, costos y descuentos 1–10 con orden y códigos. La fecha de último cambio de precio no determina por sí sola si la fila está vigente: T055 se trata como foto actual. No convertir códigos numéricos a `float8` para las claves.

### 2. Plan sin escritura

Resolver claves contra los maestros del módulo destino: `inventory` para `product_site_id`, `procurement_and_sourcing.pas_*` para precios. Medir por separado referencias faltantes, precios cero, sucursales sin fila, descuentos incompatibles, duplicados y pares logísticos con valores obligatorios ausentes. Guardar ejemplos y conteos por proveedor y por sucursal.

Para Barrio, por cada `(proveedor, artículo)`, la fila positiva de SGM 300 es el precio base: se publica una sola vez con `site_id=NULL` en una lista vinculada únicamente a las sucursales Barrio reales. Una fila positiva de una Barrio real que difiera en cualquier componente comercial es una excepción con `site_id` específico dentro de la lista Barrio. Si la fila real vale cero o falta, hereda el precio de 300. Si no hay precio base positivo, sólo pueden publicarse precios específicos positivos. El código 300 se excluye de las asociaciones y de los ítems de esta carga, aunque exista en algún maestro histórico de Connexa. Hay que probar en TEST que el backend restringe el fallback a los vínculos de lista y que la lista General no participa para Barrio.

Para General, mantener los precios específicos por sucursal mientras SGM sea la autoridad. Vincular la lista General sólo a sucursales reales ajenas a Barrio, evitando que un ítem de esa lista se elija en una Barrio. Mantener listas Barrio y General con códigos estables por proveedor y versiones independientes. El conjunto real elegible se captura de T100; nunca se crea el código 300 en Connexa.

### 3. Ensayo y aplicación

Ejecutar en TEST el mismo corte, con ensayo transaccional y consultas de resolución de precio en casos: Barrio con precio, Barrio sin precio, General con precio, precio cero, producto ausente, y dos listas publicadas del mismo proveedor. Comparar el neto de una muestra de OC con SGM y confirmar que descuentos e impuestos no se aplican dos veces.

Aplicar por lotes acotados y con journal. En precios, una transacción por proveedor que abarque sus listas Barrio y General: preparar versiones DRAFT, cargar ítems y descuentos desde staging, conciliar conteos y huellas, publicar y retirar versiones anteriores. Guardar el estado de TEST y PROD por separado. En reposición, incluir sólo `inv_product_site` activos y habilitados para compra; actualizar diferencias y crear faltantes desde el corte, con auditoría y `app.actor`. Para un par elegible, la foto reactiva una política inactiva. Verificar cobertura final contra el corte y contra el scope consumidor de PDD/FORECAST.

No lanzar el SQL completo adjunto: el diseño evita ordenar la fuente repetidamente y una transacción gigante sobre millones de precios.

## Mapeos candidatos

| Destino | Fuente observada | Estado |
| --- | --- | --- |
| `inv_product_site_replenishment.product_site_id` | artículo + sucursal → `inventory.inv_product_site` | Confirmar scope activo |
| `target_stock_days`, `overstock_days` | `base_stock_sucursal.q_dias_stock`, `q_dias_sobre_stock` al último cierre común | Confirmado; aplicar reglas de faltantes PDD |
| `preparation_days` | `base_stock_sucursal.dias_preparacion` | Confirmado; aplicar regla de faltantes PDD |
| `minimum_order_quantity` | `base_productos_vigentes.pedido_min` | Confirmado por la fuente PDD elegida; conciliar con existentes |
| `replenishment_method`, `apply_logistics_cost` | `t051_articulos_sucursal.c_sistematica`, `m_costo_logistico` | Confirmado por el usuario; validar cruce y valores |
| Precio `net_price`, `list_price` | T055: `i_lista_calculado`, `i_costo_base` | Mapeo existente V2; confirmar corte actual |
| Impuesto y descuentos | T055: `k_imp_internos`, `c_dtoN_comp`, `k_dtoN_comp` | Convertir fracción ×100; destino admite 1–6 |
| Proveedor, producto y local | códigos SGM → `pas_supplier.ext_code`, `pas_product.ext_code`, `pas_site.code` | Verificar cobertura actual PROD |

## Decisiones abiertas

1. Medir el universo actual de sucursales Barrio reales en SGM y Connexa, excluyendo explícitamente el código 300 de esta carga.
2. Confirmar en TEST que la resolución de precios respeta el alcance de lista y la prioridad del ítem específico sobre el base de Barrio. Medir si alguna sucursal real de Barrio no aparece en los maestros.
3. Coordinar el nuevo flujo manual V2 con el writer diario V2 para que no escriban simultáneamente en reposición o listas.

## Implementación preparada en V2

El deployment manual `sgm-carga-inicial-preflight` está definido sin schedule en `CNX_DIARCO_SYNC_V2/prefect.yaml`. La fase `capture` genera una foto T055 que incluye el código genérico 300, un universo de sucursales reales T100 y una foto de `base_productos_vigentes` + último cierre de `base_stock_sucursal` + T051. Verifica que las fuentes principales no hayan cambiado entre ambas capturas. La fase `plan` transforma el precio Barrio en base y excepciones, resuelve la cobertura de maestros PAS en TEST/PROD, informa si 300 existe en maestros Connexa sin considerarlo un bloqueo, y cuenta inserts, updates, reactivaciones, faltantes y diferencias de método frente a `base_productos_vigentes` por ambiente. El preflight hace staging temporal y termina con rollback.

El módulo de reposición contiene un writer por lotes de 1000 para aplicar un plan revisado sin competir con el lock de maestros V2. Todavía no está expuesto como fase del flujo: primero debe ejecutarse el preflight contra las bases reales y verificarse la resolución de precios Barrio/General en TEST. Tras una interrupción del writer, hay que generar un nuevo plan del mismo corte para reconciliar los lotes ya confirmados. La publicación de listas Barrio/General aún requiere su writer versionado; el writer diario V2 actual conserva el modelo por sucursal y no acepta el corte inicial versión 7.

Autor de la carga inicial confirmado: `orquestador-connexa`. En las altas se informa en `created_by` y `updated_by` cuando esas columnas existen. En actualizaciones se conserva `created_by` original y se informa `updated_by`; el trigger de Inventory recibe el mismo valor mediante `app.actor`. Las columnas de autor UUID requieren que exista exactamente un `pas_user.username='orquestador-connexa'`; el plan de precios informa y bloquea esa falta antes de publicar. Esta regla no cambia el actor del flujo diario V2 (`connexa-orquestador`). El futuro writer de precios debe aplicar la misma regla también a la relación lista–sucursal si esa tabla dispone de campos de autor.

Desde el servidor V2, con su entorno habitual, el preflight manual se invoca así:

```bash
CNX_SYNC_DESTINATIONS=prod PYTHONPATH=src python3 scripts/run_initial_preflight.py capture --component prices --destination prod --env-file /etc/connexa/forecast-prod.env
CNX_SYNC_DESTINATIONS=prod PYTHONPATH=src python3 scripts/run_initial_preflight.py plan --component prices --destination prod --env-file /etc/connexa/forecast-prod.env --cut-dir /ruta/del/corte/devuelto
```

La primera fase devuelve `cut_dir`; la segunda deja `initial_target_plan.json` en ese directorio. Revisar `status`, códigos faltantes, cantidad de ítems base/excepción y métricas de reposición. Ambos comandos están limitados a captura y plan.

Para revisar únicamente precios, agregar `--component prices` a ambos comandos. Así se omite la captura y el staging de reposición; el plan de precios sigue contrastando TEST y PROD. Este modo sólo permite el preflight, no un ensayo transaccional de publicación.

Si el archivo de entorno sólo contiene las conexiones de PROD, usar `--destination prod` en ambas fases y establecer `CNX_SYNC_DESTINATIONS=prod` en el proceso. El archivo elegido debe tener `PG_HOST`, `PG_DB`, `PG_USER`, `PG_PASSWORD` para `diarco_data` y `PGP_HOST`, `PGP_DB`, `PGP_USER`, `PGP_PASSWORD` para `connexa_platform_ms`; ambos puertos pueden omitirse si son 5432. No usar directamente un archivo de PDD/FORECAST sin comprobar la presencia y el rol de esas claves.

En la instalación informada por el usuario, las credenciales de PROD y TEST están en servidores distintos: PROD dispone de `PGP_*` y TEST de `PGT_*`. El preflight `--destination prod` no requiere `PGT_*`. `/etc/connexa/forecast-prod.env` es un candidato para PROD porque su documentación describe bloques de origen `PG` y destino `PGP`; comprobar los nombres y roles efectivos antes de usarlo. El deployment V2 exige que `env_file` se indique explícitamente para esta carga inicial.

Los archivos de entorno del servidor no están disponibles en este workspace, por lo que no se pudo ejecutar la captura ni el plan contra TEST/PROD aquí. El código se verificó por importación, compilación y casos locales de la transformación de precios y del actor; falta la prueba con catálogo y datos reales. El script de preflight requiere instalar también los módulos nuevos de `src/cnx_diarco_sync`; copiar sólo el script produce `ModuleNotFoundError`.

Después de estas respuestas, el siguiente entregable es un preflight de solo lectura con conteos del corte actual y del esquema real, seguido del ejecutable con plan, ensayo, aplicación y conciliación.

## Estado para retomar el trabajo (7 de diciembre de 2026)

- El código del preflight manual está en `CNX_DIARCO_SYNC_V2`. `capture` y `plan` son las únicas fases expuestas; ninguna escribe precios ni reposición en Connexa. El writer por lotes de reposición existe como módulo, pero todavía no está conectado al flujo. Falta implementar el writer versionado de precios Barrio/General.
- Se verificaron localmente compilación, importación de la CLI, seis casos de precio/flujo/autor y `git diff --check`. No se ejecutó contra SGM, TEST ni PROD.
- El servidor PROD informó `ModuleNotFoundError: cnx_diarco_sync.prefect_initial_flow` después de instalar sólo el script. Hay que instalar los cuatro archivos del paquete `CNX_DIARCO_SYNC_V2/dist/sgm_initial_prices_preflight_20261207_v2.tgz`. SHA-256: `88892beaf2c1c8071763f85021393758170564a5701c32b94cc4657d9e800385`. El archivo `.sha256` está junto al paquete en `dist`; `dist/` está excluido de Git.
- Después de instalarlo, ejecutar `capture --component prices --destination prod` con `/etc/connexa/forecast-prod.env`; luego `plan` con el `cut_dir` devuelto. Si el plan informa que falta el usuario PAS `orquestador-connexa`, resolver esa referencia antes de desarrollar o aplicar la publicación.
- TEST tiene `PGT_*` en otro servidor. La prueba de resolución de precio Barrio y la aplicación real siguen pendientes.
