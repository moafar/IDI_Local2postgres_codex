# Instrucciones para agentes

## Alcance y criterio de trabajo

- `up_to_postgresql` es un ETL declarativo de CSV/XLSX a PostgreSQL. La CLI resuelve la configuración, el runner lee, limpia, transforma, valida y genera un CSV procesado y un reporte JSON. La carga es opcional. Consulta [README.md](README.md) para el uso de la CLI.
- Aplica YAGNI estrictamente. Usa la solución mínima que cubra el contrato actual. Evita sobreingeniería, dependencias innecesarias y abstracciones prematuras. Limita los cambios al alcance solicitado y preserva la compatibilidad de las configuraciones, entradas, salidas y modos de carga existentes.
- Aplica economía de tokens en la inspección, el razonamiento y las respuestas. Lee primero los archivos directamente implicados y amplía la revisión según la evidencia. No inventes convenciones ni resultados de pruebas. Si la documentación, el código, el YAML o las pruebas discrepan, identifica las fuentes y deja la decisión pendiente salvo que resolverla forme parte del encargo.

## Estructura y configuración

- El código Python 3.11+ vive en `src/up_to_postgresql/`, las pruebas `test_*.py` en `tests/` y la documentación en `docs/`. Reutiliza `cli.py`, `registry.py`, `config/`, `source.py`, `readers/`, `flows/runner.py` y `loading/postgresql.py` según la responsabilidad. Declara las particularidades en el YAML del flujo y resuelve las que requieran código en su módulo de `transforms/`. La CLI y la configuración validan el contrato general. El runner orquesta mediante puntos de extensión genéricos. Mantén los componentes comunes libres de referencias y decisiones por identidad de flujo.
- Declara cada flujo en `config/flows/<flujo>.yml` con `name` igual al nombre base. El registro descubre los `.yml` automáticamente. Usa `snake_case` sin espacios ni acentos en identificadores de flujo y nombres físicos de PostgreSQL. Conserva los encabezados de origen según su contrato, incluidos espacios y acentos.
- La precedencia es `config/common.yml` → `config/env/{test,prd}.yml` → YAML del flujo. Los mapas se fusionan recursivamente y las listas se reemplazan. Usa el subconjunto YAML que admite `config/resolver.py`. La validación en ejecución está en `config/schema.py`. El [esquema JSON](config/schemas/flow.schema.json) se usa en el editor.
- `--source` es obligatorio para todos los flujos. Indica solo el nombre del archivo en `paths.input_base_dir` del entorno. El YAML declara el formato, la cabecera y la hoja cuando corresponda. Escribe bajo `paths.output_base_dir` y mantén los nombres del flujo, por defecto `<flujo>_processed.csv` y `<flujo>_report.json`. Mantén los datos locales de `data/input/` y `data/output/` fuera de Git.

## Incorporar un pipeline

1. Define el contrato a partir de una muestra representativa. Configura tipo de origen y cabecera de base uno. Para CSV declara codificación y delimitador cuando corresponda. Para XLSX declara la hoja en el YAML. Reutiliza `ReaderFactory` y `read_source`. Consulta [docs/readers.md](docs/readers.md).
2. Declara `processing`, `validation`, `output` y las transformaciones necesarias en el YAML. Los lectores conservan los valores como texto, incluidos códigos con ceros iniciales y cadenas vacías. Activa la limpieza de filas o columnas completamente vacías y el recorte de espacios según el contrato. Reutiliza las transformaciones existentes cuando encajen.
3. Declara columnas requeridas y una clave de duplicados si está justificada. Sin clave, el runner compara filas completas. Respeta las políticas `error`, `warning` y `report`. Detectar duplicados no implica eliminarlos. El flujo común transforma y proyecta antes de validar. Si el contrato exige validar el detalle antes de filtrar, conserva esa regla dentro del flujo correspondiente.
4. Si hay carga, declara tabla, modo y `column_mapping` explícito y ordenado con pares `source`/`target`. Los destinos deben ser únicos y coincidir en nombre y orden con las columnas físicas. Declara la columna física de partición cuando corresponda. Mantén preexistentes la tabla destino y `load_control`. El loader crea únicamente el staging temporal que necesita. Consulta [docs/postgresql_mapping.md](docs/postgresql_mapping.md) y [docs/postgresql_loading.md](docs/postgresql_loading.md).
5. Valida la configuración mediante la CLI y prueba `--env test --source <archivo> --execute` con datos de prueba y sin `--load`. Comprueba el CSV y el reporte. Documenta solo el contrato particular necesario y remite al YAML y a las pruebas para los detalles.

## Contrato físico y Power BI

- Almacena **todas las columnas de datos** de las tablas destino como `TEXT`, incluidas fechas, códigos, cantidades y campos derivados. `load_control` es una tabla técnica con contrato propio. El loader prepara valores de texto y compara nombres y orden, pero la comprobación de tipos físicos requiere revisar el catálogo en una validación autorizada.
- El ETL resuelve limpieza, validación y derivaciones necesarias para publicar el detalle acordado. El tipado analítico, las medidas, las agregaciones y la presentación se hacen en Power BI. Conserva derivaciones ya pactadas con sus consumidores, como las de [prestacions_pendents](docs/prestacions_pendents.md).
- Consulta el YAML y las pruebas del flujo para las reglas de negocio. La partición por año de `activitat_actual` y `demanda`, la derivación de `any_revisat` de `act_compl`, la proyección sin coordenadas de `td_urgencies` y el reemplazo del corte de `prestacions_pendents` son decisiones de esos flujos.

## Carga, auditoría y entornos

- Completa todas las validaciones bloqueantes del contrato antes de iniciar cualquier modificación de datos en PostgreSQL. Un archivo inválido no debe provocar modificaciones en la tabla de destino.
- `append` añade filas. `fail` requiere una tabla vacía. `replace` sustituye todo el contenido. `replace_partition` usa staging temporal para reemplazar solo las particiones con valores no vacíos presentes en los datos preparados y falla si no encuentra ninguna. Elige el modo según el contrato del flujo.
- Conserva la atomicidad del borrado, la inserción y el registro de éxito en `load_control`. Ante un fallo, revierte la transacción y conserva el intento de auditar el error en una transacción aparte. Vincula cada carga con entorno, flujo, destino, modo, archivo real, SHA-256, recuentos y estado. Distingue las filas leídas por el ETL de las entregadas al loader y de las publicadas tras el commit.
- El loader bloquea un hash ya cargado con éxito para el mismo flujo y tabla dentro del esquema. Usa `reload_existing_hash: true` solo para una recarga deliberada y autorizada. Mantén estable el fichero durante la ejecución para que el hash corresponda a lo procesado.
- **No ejecutes cargas ni modifiques datos o esquemas en PostgreSQL sin autorización explícita**, incluido TEST. Verifica archivo, entorno, esquema, tabla, modo y alcance antes de una carga autorizada. Valida primero en `test` y requiere autorización específica para `prd`. Conserva la confirmación interactiva de `--execute --load`. Usa `POSTGRES_PASSWORD` o el prompt, y mantén credenciales y datos sensibles fuera de Git y de los reportes.

## Pruebas y Git

- Usa `pytest` y `ruff check` conforme a [pyproject.toml](pyproject.toml). Prioriza fixtures sintéticos en `tmp_path` y conexiones simuladas como en `tests/test_postgresql_loading.py`. Cubre según el cambio la resolución de configuración, la preservación de texto, las validaciones, el CSV, el reporte y la ejecución sin conexión. Para cambios de carga verifica el modo, el alcance del reemplazo, el control por hash y el rollback. Ejecuta las regresiones pertinentes y declara qué pasó, falló, se omitió o depende de muestras locales.
- Revisa `git status` y el diff. Preserva los cambios ajenos y evita cambios colaterales. No hagas commits, merges ni push sin autorización. Tampoco uses operaciones destructivas como `git reset --hard`, `git clean`, restauraciones que descarten trabajo o push forzado sin autorización explícita.

## Discrepancias conocidas

Consulta [docs/known_issues.md](docs/known_issues.md).
