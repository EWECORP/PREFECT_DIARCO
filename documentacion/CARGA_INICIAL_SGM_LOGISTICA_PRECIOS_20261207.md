# Carga inicial SGM → Connexa: reposición y precios de compra

Reconciliado el 08/12/2026 para la salida en vivo prevista el 09/12. El código operativo está en **CNX_DIARCO_SYNC_V2**. Este archivo conserva el contexto del origen y de reposición; el contrato operativo de precios está centralizado en [Carga inicial de precios SGM](../../CNX_DIARCO_SYNC_V2/docs/CARGA_INICIAL_PRECIOS_SGM.md). La referencia de versiones, flujos e instalaciones es [Operación vigente](../../CNX_DIARCO_SYNC_V2/docs/OPERACION_VIGENTE.md).

## Estado comprobado

- Se capturó el corte de precios `f01c8a4b-b954-4f78-a75f-245ebe06303f` desde `diarco_data`, con T055 extraída el 08/12 a las 05:02:19 ART.
- La carga Barrio/General se publicó en PROD el **08/12/2026 a las 11:49 ART**: **799 listas/versiones iniciales PUBLISHED, 320.142 ítems, 393.689 descuentos y 43.095 vínculos**, para 412 proveedores y 108 sucursales reales. Las listas se dividen en 391 Barrio y 408 General.
- La conciliación global y una verificación independiente coincidieron con el corte. Las 799 publicaciones tienen autor **`connexa-orquestador`**. La resolución SQL entrega 412.194 pares efectivos proveedor/artículo/sucursal; nueve casos de base, excepción, cero y ausencia coincidieron con SGM.
- Se ensayó con rollback en TEST y PROD antes de confirmar la carga. El ensayo no dejó versiones del corte en TEST. PROD estaba vacío al comenzar. La segunda aplicación reconoció los 412 proveedores y conservó las huellas de identidad y `xmin` de las cinco tablas, sin duplicados ni modificaciones.
- El publicador inicial está en `scripts/run_initial_prices.py` y sólo admite tablas vacías o reanudar exactamente el mismo corte. El publicador anterior por proveedor/sucursal no acepta este corte versión 7. La prueba de API/UI y el actualizador diario Barrio/General siguen pendientes.
- La captura de este corte fue sólo de precios; no acredita una foto inicial de reposición. La carga se ejecutó desde Windows y no modificó `.env`, schedules ni código instalado en Linux.
- Prefect confirmó el deployment diario en versión `2026.12.05-7e8e0ab63496`, a las 06:05 ART, con rama resiliente habilitada y precios deshabilitados. El deployment del preflight inicial no está publicado con el nombre previsto; la CLI funciona sin Prefect.

## Precios: decisiones vigentes

El contrato completo, los comandos Windows/Linux y los resultados están en el documento de V2 enlazado arriba. Sus reglas son:

1. Hasta dos listas por proveedor: Barrio y General, con vínculos limitados a sus sucursales reales y versiones independientes.
2. SGM 300 es la base positiva de Barrio por proveedor/artículo, publicada con `site_id=NULL`. Las diferencias comerciales de una Barrio real >300 generan ítems específicos. Los ceros y ausencias heredan la base; sin base positiva, sólo se publican específicos positivos.
3. General conserva precios positivos por sucursal real <300, sin fallback desde otra sucursal. El código 300 no se publica como sucursal, vínculo ni ítem específico.
4. El neto es unitario (`i_lista_calculado`), moneda ARS y cantidad unitaria 1. Se preservan impuestos, costos y la secuencia de descuentos sin volver a aplicarlos al neto. El destino admite órdenes 1–6; 7–10 no cero bloquean el corte.
5. El autor correcto de la carga inicial y diaria es `connexa-orquestador`, resuelto por usuario PAS en cada ambiente. La definición anterior con las palabras invertidas quedó corregida en código y pruebas.

El preflight usa captura inmutable, hashes y validación de claves. El writer inicial implementado prepara DRAFT, concilia y publica por proveedor en una transacción que abarca ambas listas, con journal por destino y reintento sin duplicar versiones. La continuidad diaria todavía debe implementar los cambios de versión y el retiro bajo ese mismo contrato.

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
