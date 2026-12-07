# activitat_compl_metges

Descarga acumulada anual de BusinessObjects con el detalle de actividad de médicos. Su selección es independiente de `act_compl`. El [YAML del flujo](../config/flows/activitat_compl_metges.yml) define los 64 encabezados de origen y su mapeo a nombres normalizados en el CSV procesado y en PostgreSQL.

Indica `--source activitat_compl_metges_YYYYMM.csv`. El bloque `transformations` declara el patrón del nombre y activa la validación del módulo del flujo. El archivo admite líneas vacías y cualquier orden de entrada de las columnas. Las fechas `DD/MM/AA` deben coincidir con el año del archivo y con el mes de prestación, que puede llegar hasta el mes de corte. El reporte cuenta todas las filas que participan en duplicados exactos después de limpiar. La salida conserva esas filas y las columnas vacías.

La tabla preexistente `activitat_compl_metges` requiere las 64 columnas `TEXT` en el orden del mapeo, tanto en `test` como en `prd`. Con una carga autorizada, `replace_partition` sustituye solo el año de `any_prestacio`. Las medidas y el tipado analítico corresponden a Power BI.
