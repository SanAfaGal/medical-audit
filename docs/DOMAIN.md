# Modelo de dominio y pipeline de auditoría

> Ver el [README](../README.md) para la visión general del proyecto y el setup local. Ver [docs/API.md](API.md) para la referencia de endpoints.

---

## Pipeline de auditoría

El pipeline está compuesto por etapas secuenciales. Cada etapa se activa individualmente vía `GET /api/pipeline/run/{NOMBRE_ETAPA}` y retorna líneas de log como Server-Sent Events (`[INFO]`, `[WARN]`, `[ERROR]`).

| # | Nombre de etapa | Descripción |
|---|---|---|
| 1 | `LOAD_AND_PROCESS` | Ingestar Excel SIHOS → upsert de facturas en DB. Para facturas con múltiples servicios, se aplica el tipo de servicio con **mayor prioridad configurada**. |
| 2 | `RECATEGORIZE_SERVICES` | Re-aplicar los mapeos de servicio actuales sin re-importar el Excel. |
| 3 | `RUN_STAGING` | Copiar carpetas hoja (que contienen archivos directamente) desde DRIVE a STAGE. |
| 4 | `CHECK_NESTED_FOLDERS` | Detectar carpetas en STAGE que contienen subcarpetas anidadas. |
| 5 | `DELETE_NESTED_FOLDERS` | Eliminar permanentemente (con su contenido) las subcarpetas anidadas detectadas en la etapa anterior. |
| 6 | `REMOVE_NON_PDF` | Eliminar archivos no-PDF y PDFs corruptos de STAGE. |
| 7 | `NORMALIZE_FILES` | Aplicar reglas de `PrefixCorrection` + estandarización genérica de nombres de archivo. |
| 8 | `DETECT_BLANK_DOCS` | Detectar PDFs en blanco de cualquier tipo de documento en STAGE, moverlos a `_CUARENTENA_EN_BLANCO` y registrar un hallazgo (la factura queda `PENDIENTE` y el documento se vuelve a descargar). Los PDFs corruptos no cuentan como blancos. Va antes de `DELETE_UNREADABLE_PDFS`: esa también mueve los blancos (no tienen capa de texto) y sin hallazgo. |
| 9 | `LIST_UNREADABLE_PDFS` | Identificar PDFs de factura sin capa de texto (escaneados). |
| 10 | `DELETE_UNREADABLE_PDFS` | Mover a cuarentena los PDFs de factura que no se pueden leer. |
| 11 | `DOWNLOAD_INVOICES_FROM_SIHOS` | Descargar facturas faltantes desde SIHOS vía automatización Playwright. |
| 12 | `DOWNLOAD_MEDICATION_SHEETS` | Descargar hojas de medicamentos/servicios específicos desde SIHOS. |
| 13 | `VERIFY_INVOICE_CODE` | Confirmar que cada PDF de factura contiene su propio número de factura en el texto extraído. |
| 14 | `CHECK_INVOICE_NUMBER_ON_FILES` | Verificar que los archivos dentro de cada carpeta corresponden al número de factura de esa carpeta. |
| 15 | `CHECK_FOLDERS_WITH_EXTRA_TEXT` | Detectar carpetas con texto adicional pegado al nombre canónico. |
| 16 | `NORMALIZE_DIR_NAMES` | Renombrar carpetas malformadas al ID canónico de factura. |
| 17 | `CHECK_DIRS` | Reconciliar facturas en DB vs. carpetas en disco; marcar faltantes como `FALTANTE`. |
| 18 | `MARK_UNKNOWN_DIRS` | Renombrar con prefijo `(DESCONOCIDO)` las carpetas de STAGE que tienen forma de factura pero no existen en DB. |
| 19 | `CHECK_REQUIRED_DOCS` | Validar documentos requeridos por tipo de servicio; registrar hallazgos; marcar `PENDIENTE`. |
| 20 | `REVISAR_SOBRANTES` | Revisar archivos cuyos nombres no coinciden con ningún prefijo requerido. Para cada sobrante, sugiere el tipo de documento faltante más probable (1:1 → alta confianza; N:M vía similitud `difflib` → baja confianza). El panel interactivo permite confirmar o corregir la sugerencia para renombrar el archivo en disco y resolver el hallazgo, o eliminar el archivo. |
| 21 | `VERIFY_CUFE` | Verificar el código CUFE (64+ caracteres) de factura electrónica colombiana en los PDFs. |
| 22 | `ORGANIZE` | Mover facturas elegibles (`PRESENTE`, sin hallazgos) al destino de auditoría; marcar `AUDITADA`. |
| 23 | `DOWNLOAD_DRIVE` | Sincronizar carpetas `FALTANTE` desde Google Drive; actualizar estado a `PRESENTE`. |
| 24 | `DOWNLOAD_MISSING_DOCS` | Descargar documentos faltantes específicos desde Drive para facturas con hallazgos abiertos. |
| 25 | `COMPRESS_AUDIT` | Comprimir el directorio de auditoría en un archivo ZIP. |

### Cómo reportan progreso las etapas

Todas las etapas deben verse igual para el usuario, así que el reporte está centralizado en `app/services/stage_events.py`:

- **Liveness automática (cualquier etapa).** El servidor envía un evento SSE `heartbeat` (`idle`, `elapsed`) cada 15 s sin novedades; la UI lo usa para el aviso "sin líneas nuevas… el servidor sigue ejecutando". No requiere código por etapa.
- **Trabajo bloqueante en hilo** (navegador, Drive, etc.): la librería de `app/core` recibe `event_fn(kind, i, total, item, detail)` y `cancel_event` (contrato en `app/core/helpers.py::emit_event`; `kind` ∈ `status`, `warning`, `item_start`, `item_ok`, `item_error`, `cancelled`). La etapa lo envuelve con `run_with_events(..., noun=, verb=, label=)`, que genera las líneas de log, la barra de progreso y detiene el hilo al cancelar. Un elemento fallido es `[WARN]`, nunca `[ERROR]` (un `[ERROR]` marca toda la etapa como fallida).
- **Bucles en el event loop**: emitir `progress_line(i, total, item, label)` junto a cada línea `[i/N]`.

---

## Modelo de dominio

### Estados de carpeta de factura

| Estado | Significado |
|---|---|
| `PRESENTE` | La carpeta existe en disco |
| `FALTANTE` | Carpeta no encontrada en disco ni en Drive |
| `AUDITADA` | Completamente validada y movida al destino de auditoría |
| `PENDIENTE` | Presente pero con hallazgos de documentos abiertos |
| `REVISAR` | Marcada para revisión manual |
| `ANULAR` | Marcada para anulación |

### Entidades principales

| Entidad | Descripción |
|---|---|
| **Institution** | Hospital/clínica con NIT, credenciales SIHOS (cifradas), credenciales Drive (cifradas), logo (`BYTEA`) |
| **AuditPeriod** | Periodo de facturación que agrupa un conjunto de facturas por institución |
| **Invoice** | Registro de factura importado desde SIHOS; vinculado a Admin, Contrato, ServiceType y FolderStatus |
| **Administrator** | Mapeo de string raw de SIHOS → nombre canónico de administrador por institución |
| **Contract** | Mapeo de string raw de SIHOS → nombre canónico de contrato por institución |
| **Agreement** | Vincula un par (Administrador, Contrato) a una institución |
| **Service** | Mapeo de servicio raw de SIHOS → ServiceType por institución |
| **ServiceType** | Categoría de servicio médico (hospitalización, ambulatorio, etc.); define qué documentos son requeridos vía `ServiceTypeDocument` |
| **DocType** | Tipo de documento requerido con prefijo canónico de nombre de archivo |
| **ServiceTypeDocument** | Entidad de unión que vincula un ServiceType con un DocType requerido por institución |
| **MissingFile** | Hallazgo: documento requerido faltante para una factura específica |
| **PrefixCorrection** | Mapeo de prefijo incorrecto → forma canónica correcta (ej. `OPD_` → `OPF_`) |
| **SystemSettings** | Configuración global del sistema (ruta raíz de auditoría, etc.) |
