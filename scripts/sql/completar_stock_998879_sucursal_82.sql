/*
PROPUESTA NO EJECUTADA. Investigacion del 17/12/2026.

El articulo 998879 ya existe en las 92 sucursales de Connexa y SGM.
En 82 (QX Deposito DB) faltan T060_STOCK y T061_STOCK_DIARIO.
No se determino cuando ni por que desaparecieron/no se generaron.

Este script crea exclusivamente las filas que falten en esas dos tablas,
con las mismas cantidades iniciales cero que utiliza el procedimiento
dbo.SD03_ARTICULOS_GESTION_SUC_ALTAS. No reconstruye existencias fisicas.
Conserva cualquier registro de stock que ya exista al ejecutarse.

La sucursal 41 (Base II) permanece deshabilitada, segun la regla explicita
del SP de alta y la instruccion del usuario. No se modifica T051 ni T050.
*/

USE [DiarcoP];
GO

SET NOCOUNT ON;
SET XACT_ABORT ON;

IF @@TRANCOUNT <> 0
BEGIN
    ;THROW 50000, 'Hay una transaccion abierta en esta sesion.', 1;
END;

DECLARE @CArticulo DECIMAL(6, 0) = 998879;
DECLARE @CSucursal DECIMAL(3, 0) = 82;
DECLARE @InsertadosT060 INT = 0;
DECLARE @InsertadosT061 INT = 0;

BEGIN TRY
    BEGIN TRANSACTION;

    IF NOT EXISTS (
        SELECT 1 FROM dbo.T050_ARTICULOS
        WHERE C_ARTICULO = @CArticulo
    )
    BEGIN
        ;THROW 50001, 'No existe el maestro del articulo 998879.', 1;
    END;

    IF NOT EXISTS (
        SELECT 1 FROM dbo.T051_ARTICULOS_SUCURSAL
        WHERE C_ARTICULO = @CArticulo AND C_SUCU_EMPR = @CSucursal
    )
    BEGIN
        ;THROW 50002, 'No existe la relacion articulo-sucursal 998879/82.', 1;
    END;

    IF NOT EXISTS (
        SELECT 1 FROM dbo.T060_STOCK WITH (UPDLOCK, HOLDLOCK)
        WHERE C_ARTICULO = @CArticulo AND C_SUCU_EMPR = @CSucursal
    )
    BEGIN
        INSERT INTO dbo.T060_STOCK
            (C_SUCU_EMPR, C_ARTICULO, Q_UNID_ARTICULO, Q_PESO_ARTICULO)
        VALUES (@CSucursal, @CArticulo, 0, 0);

        SET @InsertadosT060 = @@ROWCOUNT;
    END;

    IF NOT EXISTS (
        SELECT 1 FROM dbo.T061_STOCK_DIARIO WITH (UPDLOCK, HOLDLOCK)
        WHERE C_ARTICULO = @CArticulo AND C_SUCU_EMPR = @CSucursal
    )
    BEGIN
        INSERT INTO dbo.T061_STOCK_DIARIO
            (C_SUCU_EMPR, C_ARTICULO,
             Q_UNID_ARTICULO_DIA_ANT, Q_PESO_ARTICULO_DIA_ANT,
             Q_UNID_ARTICULO_VEND, Q_PESO_ARTICULO_VEND,
             Q_UNID_ARTICULO_EGRE, Q_PESO_ARTICULO_EGRE,
             Q_UNID_ARTICULO_INGR, Q_PESO_ARTICULO_INGR)
        VALUES (@CSucursal, @CArticulo, 0, 0, 0, 0, 0, 0, 0, 0);

        SET @InsertadosT061 = @@ROWCOUNT;
    END;

    COMMIT TRANSACTION;

    SELECT @CArticulo AS C_ARTICULO, @CSucursal AS C_SUCU_EMPR,
           @InsertadosT060 AS InsertadosT060, @InsertadosT061 AS InsertadosT061;

    SELECT * FROM dbo.T060_STOCK
    WHERE C_ARTICULO = @CArticulo AND C_SUCU_EMPR = @CSucursal;

    SELECT * FROM dbo.T061_STOCK_DIARIO
    WHERE C_ARTICULO = @CArticulo AND C_SUCU_EMPR = @CSucursal;
END TRY
BEGIN CATCH
    IF XACT_STATE() <> 0
        ROLLBACK TRANSACTION;

    THROW;
END CATCH;
GO
