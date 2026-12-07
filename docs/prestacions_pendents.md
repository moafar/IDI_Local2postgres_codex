# Prestaciones pendientes de IDI

El flujo publica detalle por prestación de SAP BO para Power BI. En una carga autorizada, `replace` sustituye el corte vigente. Indica el nombre `prestacions_pendents_YYYYMM.csv` en `--source`. Este comando procesa noviembre de 2026 en TEST.

```bash
python -m up_to_postgresql --flow prestacions_pendents --env test --source prestacions_pendents_202611.csv --execute
```

El nombre determina `periode_informe` (`2026-11`) y `data_tall` (`2026-11-30`). `data_tall` representa el último día natural del período informado. La extracción de SAP BO puede tener otra fecha.

## Contrato de datos

El [YAML](../config/flows/prestacions_pendents.yml) declara la estructura del CSV, el patrón mensual, los patrones de inclusión, el mapa de centros y el mapping de PostgreSQL. La cabecera es la segunda fila no vacía, después del título `Detall`. Las 31 columnas físicas, todas `TEXT`, corresponden a 25 campos de origen y seis derivados, en el orden del mapping.

El [módulo del flujo](../src/up_to_postgresql/transforms/prestacions_pendents.py) valida el nombre, la estructura del CSV y el detalle completo antes de filtrar. Rechaza claves incompletas o duplicadas, períodos o fechas de prestación incoherentes, recuentos inválidos y cortes sin filas publicables. Conserva los códigos y las dimensiones como texto. `Mes` toma el recuento en el período informado y cero en los demás. `Acumulat` toma el recuento de toda fila incluida, también para prestaciones de otros años o futuras.

## Reportes y carga

- `prestacions_pendents_report.json` corresponde a la última publicación exitosa.
- `prestacions_pendents_report_preview.json` corresponde al procesamiento sin carga y registra cero filas publicadas.
- `prestacions_pendents_report_error.json` registra la etapa, el motivo y los metadatos, hash y métricas disponibles. Los errores y las cancelaciones conservan el reporte de publicación anterior.

La confirmación de carga se solicita después de validar. El loader registra en `load_control.rows_read` las filas entregadas tras el filtro. El reporte distingue el detalle leído, las filas incluidas y las publicadas tras el commit. Mantén el archivo estable durante el procesamiento y la carga. El SHA-256 se calcula sobre los bytes. Renombrar un archivo ya publicado conserva su hash, por lo que su recarga exige el override deliberado de `reload_existing_hash` y la autorización correspondiente. [Contrato del loader](postgresql_loading.md)

## Conciliación histórica

Controles de la muestra original para `2026-10`, documentados en el diagnóstico de `a5b7b16`. La prueba de reconciliación requiere esa muestra con el nombre mensual `prestacions_pendents_202610.csv`.

| Detalle | Filas | Suma del recuento | Filas de 2026-10 | Suma del recuento de 2026-10 |
| --- | ---: | ---: | ---: | ---: |
| Leído antes del filtro | 252.901 | 252.901 | 27.918 | 27.918 |
| Intervencionista antes del filtro | 911 | 911 | 118 | 118 |
| Excluido | 108 | 108 | 3 | 3 |
| Incluido | 252.793 | 252.793 | 27.915 | 27.915 |

- En todo el detalle, la clave `Centre Codi` + `Prestació número` da **252.901 claves distintas**, **0 filas con algún componente vacío** y **0 filas duplicadas**, contando todos los miembros de cada grupo repetido.
- Los 252.901 registros de detalle tienen 25 campos. Hay 143 regiones sanitarias vacías, 7.819 UT solicitantes vacías, 154.039 códigos de máquina vacíos y 154.204 descripciones de máquina vacías.
- Todas las fechas de prestación tienen formato `DD/MM/AA` y son fechas válidas. Hay 0 fechas vacías y 0 discrepancias entre fecha, período y año de prestación. Los años van de 2021 a 2030. Las 89.164 filas incluidas con fecha de prestación posterior al corte contribuyen a `Acumulat`.
- El recuento es 1 en todas las filas de esta muestra. La lógica calcula las sumas a partir del recuento de cada fila.
