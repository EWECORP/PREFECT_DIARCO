# Continuidad del refresco de precios — cierre del 16/12/2026

El usuario detuvo el trabajo a las 23:11 ART para retomar mañana desde otra terminal. La referencia completa y vigente está en **CNX_DIARCO_SYNC_V2/docs/CIERRE_PRECIOS_PROD_20261216.md**, publicada en [el repositorio V2](https://github.com/EWECORP/CNX_DIARCO_SYNC_V2/blob/main/docs/CIERRE_PRECIOS_PROD_20261216.md).

## Ya realizado

- Instalación manual del componente de fuente corregido en Windows DMZ: `E:\ETL\ETL_DIARCO`, runtime `E:\ETL\CNX_PRECIOS_RUNTIME\Scripts\python.exe`, ODBC Driver 17. No se usa Git para desplegar ese servidor.
- Código de la entrega fuente desplegada: commit `41a5ab06643e863de5559f900446ff0cecd03d89`. Los cambios posteriores de cierre son documentación; no requieren reinstalar ese componente.
- Tabla independiente `diarco_data.price_snapshot.t055_articulos_condcompra_costos` inicializada por el ETL postgres. Vistas a maestros SRC y permisos de lectura a connexa_user.
- El refresco dirigido copia STG actual a esa tabla y registra evidencia atómica en `integration_control.price_source_refresh`; el diario mantiene su caché SRC y su comportamiento anterior.
- Los refrescos productivos corrigieron el fallo inicial de volumen y completaron con 1.658.778 filas: General 845.478 y Barrio 813.300. No se bajaron los umbrales de volumen.
- SGM → Connexa publicó y verificó 68 versiones nuevas de 44 proveedores: 48.961 cambios confirmados, 135.976 ítems y 179.445 descuentos. Se conservaron las 68 versiones previas.
- Cursor común actual: `23fc4578-dab8-4c3a-b27d-c726fe75c349`, **ya aplicado**. No reinicializar con el corte del 14/12 ni repetir su carga.

## Estado al detenerse

Deployment fuente: `sgm-price-source-refresh/precios-refresco-fuente-prod`, ID `9a3e5506-1965-4ce2-97d7-d3c2d48c3c2e`, pool `dmz-diarco`, cola `replicas-dmz`. Reutiliza el worker existente con el runtime aislado mediante command. YAML operativo: `E:\ETL\ETL_DIARCO\ops-precios\prefect-precios-dmz.yaml`. `CNX_PRICE_SOURCE_REFRESH_ENABLED=true`, **sin schedule**. Sólo corre al ser solicitado por el coordinador o manualmente.

Ambos coordinadores Linux están desplegados pero **apply=false, gates persistentes cerrados y schedules inactivos**. La entrada de las 07:15 y la salida cada diez minutos no se activaron. El diario de maestros conserva precios deshabilitados. No modificar sus configuraciones ni crear otros workers al retomar.

Última observación outbound V2: `e3caec9b-5364-4658-8027-ce79da5b2070`, Completed, BLOCKED_GALL=1, BLOCKED_SCOPE=1 y READY=2. Falta revisar los planes detallados y luego continuar la habilitación y validación de automatización con el usuario. El perfil de salida está limitado al piloto aprobado 31820/72659, General y Barrio; no se amplía por este cierre.

Las fotos, planes y recibos de negocio están en Linux bajo `/var/lib/connexa/price-exchange`; los controles están en PostgreSQL y los logs en Prefect central. `runs/`, `dist/`, entornos y credenciales no se publican en Git. El avance no depende de conservar esta conversación ni de reutilizar la PC de hoy.

Al retomar en una PC de desarrollo, revisar cambios locales, actualizar `main` de ambos repositorios y leer primero el cierre V2. No confundir el manifiesto nuevo de documentación con una instalación adicional en PROD: allí quedó `2026.12.16-2140bb46516a` en la carpeta física `/srv/CNX_DIARCO_SYNC_V2/precios/2026.12.16-c25bc0aec635`.
