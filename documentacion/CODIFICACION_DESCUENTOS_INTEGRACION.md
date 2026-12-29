# Cambio en la carga de descuentos de las listas de precios de compra

Hasta ahora el código del descuento del SGM venía como texto, en la descripción ("SGM descuento 1 código 105").
Desde ahora cada descuento se identifica con un **código de descuento**, que apunta a un catálogo nuevo:
`procurement_and_sourcing.pas_purchase_discount_code`. Es el equivalente de la T116 del SGM.

## Códigos disponibles

| Código | Abrev. | Descripción |
|---|---|---|
| 102 | BP | Bimestral pago |
| 103 | CP | Cuatrimestral pago |
| 105 | FP | Factura |
| 107 | MP | MP |
| 108 | PP | PP |
| 109 | TP | TP |
| 112 | SP | Semestral pago |
| 113 | AC | Acciones comerciales |
| 114 | FL | Descuento por flete |
| 201 | BM | Bimestral mercadería |
| 204 | FM | Factura mercadería |
| 206 | MM | MM |
| 210 | CM | Cuatrimestral mercadería |
| 211 | SM | Semestral mercadería |

## Carga por API (`POST /v1/purchase-price-list-item`)

En cada elemento de `discounts[]` hay que mandar el código en el campo `discountCode` y dejar de usar la descripción:

```json
"discounts": [
  { "discountOrder": 1, "discountPercentage": 1.2, "discountCode": "105" },
  { "discountOrder": 2, "discountPercentage": 3,   "discountCode": "105" }
]
```

- **Código inválido:** si mandan un código que no existe en el catálogo, el ítem se rechaza con error.
- **Sin código:** un descuento con % mayor a 0 toma el 105 (Factura) por defecto.
- **Descripción:** si el descuento tiene código, la descripción se ignora y queda vacía.
- **MP 1, 2 y 3:** se siguen mandando en `discountMp`, `discountMp2` y `discountMp3`. El código 107 se asigna solo.

## Carga directa en la base

En `pas_purchase_price_list_item_discount`:

- **Código:** completar `discount_code_id` con el `id` del catálogo:

  ```sql
  (SELECT id FROM procurement_and_sourcing.pas_purchase_discount_code WHERE code = '105')
  ```

- **Descripción:** dejar `discount_description` en `NULL`.

En `pas_purchase_price_list_item`, cada MP con valor mayor a 0 lleva el código 107:

| % del MP | Columna del código |
|---|---|
| `discount_mp` | `discount_mp_code_id` |
| `discount_mp_2` | `discount_mp_2_code_id` |
| `discount_mp_3` | `discount_mp_3_code_id` |

Si el MP está vacío o en 0, su columna de código va en `NULL`.

### Importación de descuentos desde SGM (22/12/2026)

Los descuentos positivos cuyo código SGM es **107** se guardan exclusivamente
en el ítem: el primero en `discount_mp`, el segundo en `discount_mp_2` y el
tercero en `discount_mp_3`, siguiendo su orden en SGM. El valor es un porcentaje:
una fracción SGM `0.03` se guarda como `3`.

Cada columna `*_code_id` contiene el **UUID** del catálogo con `code='107'`,
no el entero 107. Los slots MP no utilizados y sus referencias quedan en NULL.
Si un ítem tiene más de tres MP positivos, la carga se rechaza antes de escribir.

Para Connexa → SGM, el orden confirmado es: primero los descuentos 105/FP del
detalle, después MP1/MP2/MP3 del ítem y finalmente los demás códigos del detalle.
Se conserva el orden relativo dentro de cada grupo, con slots consecutivos en
SGM. El neto publicado no vuelve a calcularse. La política nueva se identifica
como `published-v3`; los planes históricos sellados mantienen su interpretación.

Los demás códigos se guardan en `pas_purchase_price_list_item_discount`.
Conservan su orden relativo; se descuentan del número de orden las posiciones
ocupadas por MP positivos anteriores. No se duplican los 107 en el detalle.
No se vuelven a aplicar descuentos al precio neto que llega de SGM.

## Otros puntos

- **Unidad de medida:** cargar siempre `uomId` (en la base, la columna de unidad del ítem). Hoy hay listas que llegaron sin unidad y eso trae problemas al editarlas desde Connexa.
- **Lo ya cargado:** los descuentos con descripción "SGM descuento N código NNN" se convierten solos con la migración del cambio. No hay que volver a cargarlos.
- **Orden de los descuentos:** los MP 107 se separan como se indica arriba; los demás conservan su orden relativo y porcentaje en el detalle.
