/*
Alta manual del articulo 998879 en DiarcoP. Preparado el 17/12/2026.
Alta ejecutada el 17/12/2026 a las 16:22 (America/Buenos_Aires).
Resultado: codigo 0 y mensaje vacio; transaccion confirmada.
Verificacion posterior con otra conexion: T050 y T052 correctos;
109 filas en T055 y 109 en T710, coincidentes con las sucursales
no virtuales; un registro de alta en T803, PARAM_VARIOS e INFO_NUTRICIONAL.
Comprobantes locales:
  logs/alta_articulo_998879_20261217_ejecucion.json
  logs/alta_articulo_998879_20261217_verificacion.json

Datos consultados en Connexa PROD (connexa_platform_ms):
  inventory.inv_product, inv_category, inv_product_supplier,
  inv_supplier, inv_barcode e inv_logistic_variable.
  Producto UUID: f6135a4a-9c92-4b1a-ad29-4685f0801f17.

Valores que requieren distinguirse de los datos directos de Connexa:
  - MARCA CONFIRMADA POR EL USUARIO: 1680, PASEO.
    Connexa tiene brand_id = NULL; se usa la marca del catalogo
    dbo.T115_MARCAS confirmada para esta recuperacion.
    T050.C_MARCA no admite NULL.
  - c_ib = 99 y c_iva = 1 reproducen SP_SGM_CONNEXA_PRODUCT_CREATE.
    Connexa no tiene registros inv_product_tax para este producto.
    En T110_IVA, el codigo 1 corresponde al coeficiente 0.210.
  - Los parametros sin equivalencia verificada conservan los valores
    fijos de la interfaz o los predeterminados del SP adjunto.
    Por eso q_peso y c_unidad_medida/q_unidad_medida quedan en cero:
    label_value = 250, label_uom_id = 'g' no se convierten sin un mapeo
    confirmado. Tampoco se equiparan vida util, vencimiento nutricional
    ni dias minimos antes del vencimiento.
  - m_a_dar_de_baja = 'N' refleja status_id = 1, como hace la interfaz
    SP_SGM_CONNEXA_PRODUCT_UPDATE. El alta inicial usa 'S' hasta aprobar.
  - No hay DUN14, EAN alternativos ni informacion nutricional en Connexa.
    Los valores vacios/cero de esos campos son los predeterminados,
    no mediciones nutricionales ni certificaciones del producto.
  - sbasconcelo se trunca a sbasconcel por el limite VARCHAR(10) del SP.

Comprobaciones de solo lectura en SGM al preparar el archivo:
  T050: articulo inexistente; T053: articulo autorizado; EAN libre.
  Proveedor y los cinco niveles de categoria existentes.
  Sin filas previas del articulo en T052, T055, T710, PARAM_VARIOS
  ni INFO_NUTRICIONAL. Estas comprobaciones corresponden a ese momento.

El SP fija M_LISTO_PARA_VENTA = 'N' y crea condiciones de compra
por sucursal, pero no recibe el precio de compra ni el precio de venta.
Los 81 parametros se envian de forma explicita.
*/

USE [DiarcoP];
GO

SET NOCOUNT ON;
SET XACT_ABORT ON;

-- Ejecutar en una sesion sin otra transaccion pendiente.
IF @@TRANCOUNT <> 0
BEGIN
    ;THROW 50000, 'Hay una transaccion abierta en esta sesion.', 1;
END;

DECLARE @Resultado INT;
DECLARE @Mensaje VARCHAR(255) = '';
DECLARE @ErrorAlta NVARCHAR(2048);

BEGIN TRY
    BEGIN TRANSACTION;

    EXEC @Resultado = dbo.SD03_ARTICULOS_GESTION_ALTA
        @c_articulo                = 998879,
        @c_familia                 = 5,
        @c_rubro                   = 2853,
        @c_rubro_1                 = 2890,
        @c_rubro_2                 = 2891,
        @c_rubro_3                 = 2892,
        @c_rubro_4                 = 0,
        @c_proveedor               = 2676,
        @n_articulo                = 'Galletitas Paseo Ocho Semillas x 250 Gr',
        @n_articulofact            = 'GALL.PASEO 8SEM.250',
        @c_familia_anterior        = 0,
        @d_rubro_anterior          = '.',
        @c_marca                   = 1680, -- PASEO: marca confirmada por el usuario.
        @c_ib                      = 99,   -- Valor fijo de la interfaz.
        @c_iva                     = 1,    -- Valor fijo de la interfaz; T110: 21%.
        @c_envase                  = 0,
        @q_peso                    = 0.000,
        @m_vende                   = 'N',  -- weight_variable = false.
        @m_exporta                 = 'N',
        @m_promocion               = 'N',
        @m_importado               = 'N',
        @m_institucional           = 'N',
        @m_a_dar_de_baja           = 'N',  -- status_id = 1 en Connexa.
        @M_BEBIDA_ALCOHOLICA        = 'N',
        @m_consignacion            = 'N',
        @m_tarJeta_de_credito       = 'N',
        @c_ean13                   = '7792180147677',
        @c_dun14                   = '',
        @q_factorespecial          = 0,
        @q_factorproveedor         = 14,   -- inv_logistic_variable.purchase_factor.
        @u_pisopaletizado          = 8,    -- boxes_per_layer.
        @u_altpaletizado           = 9,    -- pallet_layers.
        @c_articulo_proveedor      = 'BIZ0443',
        @N_PAIS_ORIGEN             = 'Argentina', -- Predeterminado del SP.
        @c_unidad_medida           = 0,
        @q_unidad_medida           = 0.000,
        @vchUsuario                = 'sbasconcel',
        @vchTerminal               = 'CONNEXA',
        @c_sucu_empr               = 1,    -- El cuerpo del SP no usa este parametro.
        @C_PROVINCIA_TRANSP_1       = 1,
        @C_UNICO_PRODUCTO_TRANSP_1  = 0,
        @C_UNID_MEDIDA_TRANSP_1     = 0,
        @M_CELIACO                 = 'N',
        @M_ENVASE_VACIO            = 'N',
        @C_COMPRADOR               = 0,    -- buyer_code no informado en el producto.
        @M_SENSIBLE_VENTA           = 'N',
        @c_articulo_alternativo    = 0,
        @C_CLASIFICACION_COMPRA    = 3,
        @C_PRESENTACION            = 0,
        @C_EAN_ALTERNATIVO_1        = '',
        @C_EAN_ALTERNATIVO_2        = '',
        @C_EAN_ALTERNATIVO_3        = '',
        @C_EAN_ALTERNATIVO_4        = '',
        @M_PRECIO_CUIDADO          = 'N',
        @M_AHORA12                 = 'N',
        @M_H12_DIAS                = '0000000',
        @M_AHORA18                 = 'N',
        @M_H18_DIAS                = '0000000',
        @M_MERCADOLIBRE            = 'N',
        @M_H_NACION                = 'N',
        @M_H_NACION_DIAS           = '0000000',
        @M_COSTO_LOGISTICO          = 'N',
        @C_IVA_VENTAS              = 1,
        @C_IVA_VENTAS_CF           = 1,
        @U_CODIGO_CPC              = '',
        @M_KOSHER                  = 'N',
        @C_VENCIMIENTO             = 0,
        @N_ORIGEN                  = ' ',
        @N_CONSERVACION            = ' ',
        @N_RECETAS                 = ' ',
        @N_TABLA_NUTRICIONAL        = 'N',
        @N_PORCION                 = ' ',
        @C_VALOR_ENERGETICO         = 0,
        @C_CARBOHIDRATOS            = 0,
        @C_PROTEINAS               = 0,
        @C_GRASAS_TOTALES          = 0,
        @C_GRASAS_SATURADAS        = 0,
        @C_GRASAS_TRANS            = 0,
        @C_FIBRA                   = 0,
        @C_SODIO                   = 0,
        @vchMensaje                = @Mensaje OUTPUT;

    IF ISNULL(@Resultado, 99) <> 0
    BEGIN
        SET @ErrorAlta = CONCAT(
            'Alta cancelada. Codigo ', ISNULL(@Resultado, 99), ': ',
            COALESCE(NULLIF(@Mensaje, ''), 'Sin mensaje del procedimiento.')
        );
        ;THROW 50001, @ErrorAlta, 1;
    END;

    COMMIT TRANSACTION;

    SELECT @Resultado AS CodigoRetorno, @Mensaje AS Mensaje;

    SELECT C_ARTICULO, N_ARTICULO, N_ARTICULO_FACT,
           C_PROVEEDOR_PRIMARIO, C_MARCA, C_EAN, C_DUN14,
           M_A_DAR_DE_BAJA, M_LISTO_PARA_VENTA
    FROM dbo.T050_ARTICULOS
    WHERE C_ARTICULO = 998879;

    SELECT C_ARTICULO, C_PROVEEDOR, C_ARTICULO_PROVEEDOR,
           Q_FACTOR_PROVEEDOR, U_PISO_PALETIZADO, U_ALTURA_PALETIZADO
    FROM dbo.T052_ARTICULOS_PROVEEDOR
    WHERE C_ARTICULO = 998879 AND C_PROVEEDOR = 2676;
END TRY
BEGIN CATCH
    IF XACT_STATE() <> 0
        ROLLBACK TRANSACTION;

    THROW;
END CATCH;
GO
