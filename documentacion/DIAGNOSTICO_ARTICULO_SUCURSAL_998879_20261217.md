# Articulo 998879: relaciones con sucursales

Revision del 17/12/2026 sobre Connexa PROD y SGM `DiarcoP`, realizada con consultas de solo lectura. No se modificaron datos durante esta investigacion.

Las **92 relaciones Articulo-Sucursal de Connexa existen en SGM**. Los conjuntos de codigos de sucursal coinciden exactamente, sin faltantes ni duplicados. Las filas de `T051_ARTICULOS_SUCURSAL` fueron creadas el 10/12/2026 entre las 09:16:20 y 09:16:50, hora argentina, antes de la recuperacion del maestro `T050` realizada el 17/12.

| Tabla SGM | Filas del articulo | Sucursales |
| --- | ---: | ---: |
| T051_ARTICULOS_SUCURSAL | 92 | 92 |
| T051_ARTICULOS_SUCURSAL_ESTADIST | 92 | 92 |
| T060_STOCK | 91 | 91 |
| T061_STOCK_DIARIO | 91 | 91 |
| T801_HIST_CAMB_PRECIOS | 92 | 92 |

## Sucursal 41: Base II

`M_HABILITADO_SUCU = 'N'` corresponde a una regla explicita de `dbo.SD03_ARTICULOS_GESTION_SUC_ALTAS`: para las sucursales 41 y 300 el procedimiento fuerza la deshabilitacion. Aunque Connexa tiene la relacion activa, no corresponde interpretarlo como un alta faltante. El usuario indico mantener deshabilitada la sucursal 41.

Las 92 filas tienen `M_LISTO_PARA_VENTA_SUCU = 'S'`. Las otras 91 sucursales tienen `M_HABILITADO_SUCU = 'S'`.

## Sucursal 82: QX Deposito DB

Existen `T051` y su registro estadistico, pero faltan las filas de `T060_STOCK` y `T061_STOCK_DIARIO`. Es la unica sucursal del articulo con estas ausencias. El SP estandar de alta intenta crear ambos registros con cantidades iniciales cero.

La causa y el momento de estas ausencias no quedaron determinados. En la sucursal 82 tambien hay otros 24 articulos con `T051` sin `T060`; esa observacion no prueba que la ausencia sea intencional. No se encontraron triggers en las tres tablas revisadas ni una regla especifica para excluir 82 dentro del SP de alta.

Se preparo [completar_stock_998879_sucursal_82.sql](../scripts/sql/completar_stock_998879_sucursal_82.sql), **sin ejecutarlo**. Crea solo los registros faltantes para `998879/82`, con la inicializacion en cero del SP estandar, dentro de una transaccion y sin modificar filas existentes. No calcula ni reconstruye stock fisico.

## Comportamiento de la interfaz

`dbo.SP_SGM_CONNEXA_PRODUCT_SITE_CREATE` llama a `dbo.SD03_ARTICULOS_GESTION_SUC_ALTAS`. Repetir esa llamada para estas relaciones devolveria codigo 98, porque las filas de `T051` ya existen; no repararia los dos registros auxiliares faltantes.

Los ultimos eventos examinados reportan `Articulo Existente en la Sucursal, Alta Cancelada`, incluidos reintentos para 18 y 19. La firma vigente del SP de sucursal no exige que el maestro exista en `T050` antes de crear `T051`, lo que explica que puedan existir relaciones anteriores al alta recuperada del maestro.

La interfaz inicializa precio y costo en cero, factor de venta en 1, sistematica en 0 y no mapea `supply_type` ni el centro abastecedor al alta de SGM. Los 92 registros tienen esos valores iniciales. Esta comprobacion certifica la existencia de las relaciones; no certifica precios ni reposicion operativa completa.

El maestro `T050` sigue con `M_BAJA = 'N'`, `M_A_DAR_DE_BAJA = 'N'` y `M_LISTO_PARA_VENTA = 'N'`, segun el alta ya ejecutada. La habilitacion de venta global es distinta de la habilitacion por sucursal.

Evidencia local adicional: `logs/diagnostico_articulo_sucursal_998879_20261217_auxiliares.json`.
