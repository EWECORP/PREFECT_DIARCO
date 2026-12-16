# Carga inicial SGM → Connexa: reposición y precios de compra

Reconciliado el 08/12/2026 para la salida en vivo prevista el 09/12. El código operativo está en **CNX_DIARCO_SYNC_V2**. Este archivo conserva el contexto del origen y de reposición; el contrato operativo de precios está centralizado en [Carga inicial de precios SGM](../../CNX_DIARCO_SYNC_V2/docs/CARGA_INICIAL_PRECIOS_SGM.md). La referencia de versiones, flujos e instalaciones es [Operación vigente](../../CNX_DIARCO_SYNC_V2/docs/OPERACION_VIGENTE.md).

## Primer envío Connexa → SGM del 16/12

**Estrategia posterior de despliegue, aún no activada:** el usuario propuso Connexa → SGM cada diez minutos y acordó SGM → Connexa inicialmente a las **07:15 ART** cada día, con ejecución manual bajo demanda. La propuesta de dos deployments, fuente fresca y coordinación compartida está centralizada en [Estrategia de despliegue de precios](../../CNX_DIARCO_SYNC_V2/docs/ESTRATEGIA_DESPLIEGUE_PRECIOS.md). El refresco específico SGM → DMZ → PostgreSQL debe coordinarse desde ETL_DIARCO antes de automatizar la entrada.

**Continuación Barrio completada a las 14:32 ART:** el proveedor 31820/artículo 72659 quedó a 60.862,36 en las 113 condiciones de `DIARCO-BARRIO / DiarcoBarrio`, incluida su base 300, y en el espejo 300 de DiarcoP. Se usó el vínculo DMZ y el procedimiento `_DB` después de verificar los permisos habilitados y su definición. El alcance nativo incluye 57 sucursales activas y otras 55 filas; no hay excepciones comerciales. General, T051 y la publicación Connexa conservaron sus hashes. Se confirmó un solo registro T801 central adicional y ninguno en Barrio. La repetición no ejecutó los procedimientos. Ver [operación Barrio](../../CNX_DIARCO_SYNC_V2/docs/PUBLICACION_PRECIOS_BARRIO_SGM.md). Los datos que siguen describen el primer paso General.

Se publicó el artículo **72659 del proveedor 31820** a **60.862,36** en las **51 condiciones General existentes (<300)**, con autorización del usuario sobre el alcance. La lista Gazebos fue creada por `ctavernise` y publicada por `ldamico`. Se utilizó `DiarcoP.dbo.SD03_COND_COMPRA_COSTOS_UPDATE`, con usuario `CONNEXA`: 51 cambios T055 y 51 entradas T801, confirmados el 16/12 a las 12:28 ART. El ensayo previo revirtió completamente; la repetición no modificó T055 ni generó historial. T051, base Barrio 300 y la publicación Connexa conservaron sus hashes.

La rutina manual v1 y los acuses centrales están implementados en V2. El contrato sólo cubre precios unitarios simples sobre claves existentes; descuentos, impuestos internos, altas nuevas y base 300 siguen bloqueados. No hay programación nueva ni despliegue Linux. La operación está centralizada en [Publicación de precios Connexa → SGM](../../CNX_DIARCO_SYNC_V2/docs/PUBLICACION_PRECIOS_CONNEXA_SGM.md).

**Desde este envío ya no puede usarse `--no-prior-connexa-exports`.** El preflight consulta el recibo central y rechaza esa suposición aunque la réplica todavía esté retrasada. Los apartados siguientes conservan los antecedentes del 14/12 y 08/12.

## Actualización posterior del 14/12

Se incorporaron en Connexa PROD **70.692 cambios propios de SGM**, mediante **151 versiones nuevas para 100 proveedores**, vigentes desde el 14/12. La transacción terminó a las 07:55 ART y quedó registrada en [Prefect](https://orquestador.connexa-cloud.com/runs/flow-run/13bd3a40-040a-487e-9220-d8b3dcff543a). Se conservaron las 150 versiones anteriores y sus referencias; la lista Barrio del proveedor 36506 es nueva. Los 170.168 ítems y 202.200 descuentos anteriores conservaron sus hashes. Las novedades de Connexa del proveedor 2676 también permanecieron intactas.

El usuario confirmó que todavía no hubo envíos de precios desde Connexa a SGM y definió **`CONNEXA`** como identidad exclusiva para las futuras interfaces. El campo de usuario del último cambio de precio base es `char(10)`. Se aplicaron también 457 diferencias comerciales comprobadas entre fotos aunque su fecha base fuera anterior, amparadas por esa confirmación de que aún no hubo envíos; el supuesto no se reutiliza después de la primera exportación.

La salida Connexa → SGM tiene un preflight implementado, pero **no un writer habilitado**: falta confirmar con SGM el circuito autorizado, sus recálculos y auditoría, y resolver el código SGM de un producto y el alcance de precios genéricos de GALL. No se escribió en SGM ni en sus réplicas. La comparación posterior no volvió a detectar como novedades Connexa las versiones recién recibidas de SGM. No se habilitó programación diaria ni se cambiaron los deployments existentes.

El contrato actual, los pendientes y las rutinas están en [Intercambio de precios de compra](../../CNX_DIARCO_SYNC_V2/docs/INTERCAMBIO_PRECIOS_COMPRA_SGM.md). Los apartados siguientes describen la inicialización del 08/12.

## Estado comprobado

- **Foto completa publicada en PROD el 08/12/2026 a las 19:55 ART**, sin filtrar `T050.ok_compra`: **1.262 listas, 792.285 ítems, 834.908 descuentos y 68.082 vínculos**, para 650 proveedores, 8.775 artículos y 108 sucursales reales. Hay 620 listas Barrio y 642 General; todas tienen una sola versión inicial número 1 PUBLISHED. No se conservaron versiones anteriores.
- Corte vigente `cf046c8a-2495-423e-9668-927927696a5e`, de la misma extracción T055 del 08/12 a las 05:02:19 ART. Contiene 1.048.727 filas positivas de origen e incluye las 643.769 antes excluidas por `ok_compra`; se agregaron 472.143 ítems después de consolidar Barrio. No se cambiaron flags de los maestros ni se agregó un filtro T051.
- El ensayo completo en PROD pasó y terminó con rollback; se comprobaron los conteos originales y cero versiones del nuevo corte antes de confirmar una única transacción. Los dos INSERT antiguos de DBeaver que impedían tomar los bloqueos se cancelaron con autorización del usuario. Las 188 pruebas locales pasaron.
- La conciliación global y los controles independientes coinciden con el corte. Todas las publicaciones tienen autor **`connexa-orquestador`**. La resolución SQL entrega 1.084.020 pares efectivos proveedor/artículo/sucursal y las nueve muestras de base, excepción, cero y ausencia coinciden con SGM. Se conservaron íntegros los 77 cálculos existentes y las identidades y condiciones anteriores, verificados por hashes.
- El publicador está en `scripts/run_initial_prices.py`; `--previous-cut-dir` completa la única versión inicial de la misma extracción y preserva los UUID referenciados. Una repetición del mismo corte sólo verifica. El publicador anterior por proveedor/sucursal no acepta este corte versión 7. La prueba de API/UI y el actualizador diario Barrio/General siguen pendientes.
- La segunda aplicación del corte completo reconoció que ya estaba publicado; las huellas de identidad y `xmin` de las cinco tablas quedaron idénticas, sin nuevas filas ni versiones ni actualizaciones.
- La captura de este corte fue sólo de precios; no acredita una foto inicial de reposición. La carga se ejecutó desde Windows y no modificó `.env`, schedules ni código instalado en Linux.
- Prefect confirmó el deployment diario en versión `2026.12.05-7e8e0ab63496`, a las 06:05 ART, con rama resiliente habilitada y precios deshabilitados. El deployment del preflight inicial no está publicado con el nombre previsto; la CLI funciona sin Prefect.

## Precios: decisiones vigentes

El contrato completo, los comandos Windows/Linux y los resultados están en el documento de V2 enlazado arriba. Sus reglas son:

1. Hasta dos listas por proveedor: Barrio y General, con vínculos limitados a sus sucursales reales y versiones independientes.
2. SGM 300 es la base positiva de Barrio por proveedor/artículo, publicada con `site_id=NULL`. Las diferencias comerciales de una Barrio real >300 generan ítems específicos. Los ceros y ausencias heredan la base; sin base positiva, sólo se publican específicos positivos.
3. General conserva precios positivos por sucursal real <300, sin fallback desde otra sucursal. El código 300 no se publica como sucursal, vínculo ni ítem específico.
4. El neto es unitario (`i_lista_calculado`), moneda ARS y cantidad unitaria 1. Se preservan impuestos, costos y la secuencia de descuentos sin volver a aplicarlos al neto. El destino admite órdenes 1–6; 7–10 no cero bloquean el corte.
5. El autor correcto de la carga inicial y diaria es `connexa-orquestador`, resuelto por usuario PAS en cada ambiente. La definición anterior con las palabras invertidas quedó corregida en código y pruebas.
6. Los precios no se filtran por `T050.ok_compra`. Se mantienen las exclusiones de artículos dados de baja o marcados para baja, proveedor 9, artículo 61100 y proveedores fuera de tipo 1/4, junto con el alcance T100 acordado.

El preflight usa captura inmutable, hashes y validación de claves. La primera publicación puede confirmar por proveedor; la ampliación de alcance inicial concilia y confirma la foto completa en una sola transacción, manteniendo una única versión por lista. Los journals son por destino y el reintento no duplica versiones. La continuidad diaria todavía debe implementar los cambios de versión y el retiro bajo ese mismo contrato.

## Reposición: contrato y trabajo pendiente

La carga inicial de reposición es otro componente. Mantiene la misma estrategia de corte y aplicación controlada, pero no fue capturada ni aplicada durante esta revisión de precios.

| Destino | Fuente acordada |
| --- | --- |
| `product_site_id` | Artículo/sucursal → `inventory.inv_product_site` |
| `target_stock_days`, `overstock_days` | `base_stock_sucursal.q_dias_stock`, `q_dias_sobre_stock`, al último cierre común |
| `preparation_days` | `base_stock_sucursal.dias_preparacion` |
| `minimum_order_quantity` | `base_productos_vigentes.pedido_min` |
| `replenishment_method`, `apply_logistics_cost` | T051: `c_sistematica`, `m_costo_logistico` |

Se deben conciliar las reglas de faltantes PDD con el estado real antes de aplicar. El writer inicial de `pipeline/initial_replenishment.py` existe por lotes de 1.000; no está expuesto como fase de la CLI inicial. El plan resuelve el scope activo/habilitado, altas, cambios y reactivaciones; el trigger recibe el actor mediante `app.actor`. Tras una interrupción se debe volver a planificar el mismo corte para reconciliar lotes confirmados.

La implementación diaria de logística no demuestra por sí sola que las reglas de carga inicial están validadas. Antecedentes: `PDD/cargas_inventory/load_environment.py`, el relevamiento de parámetros de septiembre y el preflight de octubre. Sus conteos históricos no representan el corte del 08/12.

## Diagnóstico del SQL exploratorio

El archivo `listas de precios por grupo barrio y general inicial.sql` se consideró una referencia de análisis, no el ejecutable de carga. Relee y ordena la fuente repetidamente, supone columnas y tablas no verificadas, utiliza otro criterio de precio, intenta descuentos 7–10 y modifica ítems vigentes en lugar de versionarlos. La implementación debe capturar una vez, resolver claves PAS y publicar versiones conciliadas, conservando la trazabilidad de OC.

La relación confirmada para el alcance de listas es `procurement_and_sourcing.pas_purchase_price_list_site`; los ítems usan `site_id` nullable. La prueba pendiente debe comprobar que el backend limita el fallback a esos vínculos y resuelve correctamente dos listas publicadas del mismo proveedor.

## Una sola entrega

La entrega vigente es **`2026.12.08-f08698c53841`**, commit V2 **`cc47186`**, identificada en `CNX_DIARCO_SYNC_V2/release_manifest.json`. Incorpora el publicador inicial, su verificador de muestras y la documentación de la carga real. Se verificaron **218 archivos y 177 pruebas** también desde una extracción independiente del paquete, con Python 3.12.10/Prefect 3.6.26. El SHA-256 y el inventario están en el manifiesto y en el archivo `.sha256` del paquete. La consolidación anterior `2026.12.08-dee46202aa35` no contenía todavía este writer.

Se actualizaron las referencias remotas de ambos repositorios y no se encontraron ramas divergentes antes de consolidar. La definición anterior de actor, los documentos que declaraban que no se podía consultar PROD desde Windows y el paquete parcial del 07/12 quedaron sustituidos por el estado actual de V2.

La entrega completa se genera desde V2 con `scripts/build_release.py`; se identifica con `release_manifest.json` y se verifica con `scripts/verify_release.py`. Incluye el servicio compartido de preflight y todos sus módulos. No copiar únicamente el script: esa instalación incompleta produjo el `ModuleNotFoundError` registrado el día anterior. El código de esta entrega se desarrolla en Windows; los archivos instalados en Linux todavía deben compararse con el manifiesto.

Para retomar la carga, usar el contrato y los comandos vigentes de V2. La CLI distingue `readiness` de `status=planned_only`, informa un código de salida no cero si el plan está bloqueado y guarda informes separados cuando se consulta un solo destino. Los cortes y la evidencia permanecen en `runs/`, fuera de Git y fuera del paquete de código.
