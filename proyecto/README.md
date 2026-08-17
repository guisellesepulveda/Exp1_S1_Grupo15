# Migración de procesos batch legacy del Banco XYZ

Proyecto de migración/modernización de 3 procesos batch legacy de un banco ficticio
(Banco XYZ) usando **Spring Batch 5** + **Spring Boot 3** + **PostgreSQL**. El sistema
legacy exportaba su información en archivos CSV con problemas típicos de datos sucios
(fechas en formatos distintos, montos vacíos o negativos, tipos de cuenta/transacción
inválidos, texto con tildes inconsistentes, filas duplicadas). Este proyecto recrea esos
3 procesos como Jobs de Spring Batch, validando y dejando trazabilidad de todo lo que no
se pudo procesar.

## Objetivo

Reemplazar 3 procesos batch legacy por Jobs de Spring Batch que:

1. **Reporte de transacciones diarias**: procesa `transacciones.csv`, detecta anomalías
   (montos <= 0, tipos inválidos) y genera un resumen diario.
2. **Cálculo de intereses mensuales**: procesa `intereses.csv`, calcula intereses sobre
   cuentas de ahorro/préstamo/hipoteca y guarda el saldo final.
3. **Generación de estados de cuenta anuales**: procesa `cuentas_anuales.csv`, compila el
   historial de movimientos por cuenta y genera un estado de cuenta para auditoría.

Los 3 procesos garantizan integridad de datos aplicando validación en el `ItemProcessor`
y políticas de skip/fault-tolerance de Spring Batch, dejando registro de cada fila que no
se pudo procesar.

## Estructura del código

```
src/main/java/com/bancoxyz/batch/
├── BatchApplication.java              punto de entrada Spring Boot
├── common/
│   ├── FechaUtil.java                 parsea fechas en los 4 formatos legacy
│   ├── RegistroInvalidoException.java excepcion que dispara el skip de una fila
│   └── RegistroErrorListener.java     guarda en registro_error cada fila saltada
├── transacciones/                     Job "reporteTransaccionesDiariasJob"
│   ├── Transaccion.java
│   ├── TransaccionProcessor.java
│   └── TransaccionDiariaJobConfig.java
├── intereses/                         Job "calculoInteresesMensualesJob"
│   ├── CuentaInteres.java
│   ├── InteresProcessor.java
│   └── InteresMensualJobConfig.java
└── estadocuenta/                      Job "generacionEstadosCuentaAnualesJob"
    ├── MovimientoAnual.java
    ├── MovimientoAnualProcessor.java
    └── EstadoCuentaAnualJobConfig.java
```

Cada Job sigue el mismo patrón de 3 pasos:

1. **Truncar** las tablas de resultado (para que cada corrida deje datos consistentes,
   sin ir acumulando duplicados de corridas anteriores).
2. **Cargar** (chunk step): `FlatFileItemReader` lee el CSV → `ItemProcessor` valida y
   normaliza → `JdbcBatchItemWriter` inserta en PostgreSQL.
3. **Agregar** (tasklet): calcula el resumen/reporte final a partir de la tabla cargada
   en el paso anterior.

## Reglas de manejo de errores

Cada `ItemProcessor` distingue dos tipos de problemas en los datos:

- **Anomalías "recuperables"** (monto <= 0, tipo de transacción/cuenta desconocido, edad
  fuera de rango, descripción vacía, tildes inconsistentes): se corrigen o se marcan, pero
  la fila **se guarda igual** para no perder trazabilidad de auditoría.
- **Datos irrecuperables** (fecha imposible de interpretar en ninguno de los 4 formatos,
  `id`/`cuenta_id`/`monto`/`saldo` vacíos o no numéricos): el `ItemProcessor` lanza
  `RegistroInvalidoException`. El Step está configurado con
  `.faultTolerant().skip(RegistroInvalidoException.class)`, así que Spring Batch salta esa
  fila (no frena el Job completo) y `RegistroErrorListener` la deja escrita en la tabla
  `registro_error` con el motivo, para poder auditar después qué se descartó y por qué.

Las fechas llegan mezcladas en 4 formatos (`yyyy-MM-dd`, `yyyy/MM/dd`, `dd-MM-yyyy`,
`dd/MM/yyyy`); `FechaUtil` prueba los 4 patrones en orden y devuelve `null` si ninguno
aplica (fecha invalida, ej. `2024-13-01`).

## Cómo ejecutar el proyecto

### 1. Levantar PostgreSQL

```bash
docker compose up -d
```

Esto levanta un PostgreSQL 16 en `localhost:5432` (db `bancoxyz_batch`, user/password
`bancoxyz`/`bancoxyz123`). Las tablas de negocio se crean solas al arrancar la app
(`schema-postgres.sql`); las tablas de metadata de Spring Batch (`BATCH_JOB_INSTANCE`,
etc.) las crea Spring Batch automáticamente.

### 2. Compilar

```bash
mvn clean package
```

### 3. Ejecutar cada Job

Cada uno de los 3 Jobs se corre por separado indicando su nombre:

```bash
java -jar target/batch-legacy-migration-1.0.0.jar --spring.batch.job.name=reporteTransaccionesDiariasJob
java -jar target/batch-legacy-migration-1.0.0.jar --spring.batch.job.name=calculoInteresesMensualesJob
java -jar target/batch-legacy-migration-1.0.0.jar --spring.batch.job.name=generacionEstadosCuentaAnualesJob
```

Por default los Jobs leen los CSV de `data/semana_3` (el dataset más grande y "sucio",
~1000 filas por archivo). Para probar con otra semana, se puede sobreescribir la ruta:

```bash
java -jar target/batch-legacy-migration-1.0.0.jar --spring.batch.job.name=reporteTransaccionesDiariasJob --batch.input.dir=data/semana_1
```

Los Jobs se pueden volver a correr las veces que sea necesario: cada ejecución arranca
truncando sus propias tablas de resultado y usa un `run.id` incremental automático (no
hace falta pasar parámetros extra para poder reejecutar).

### 4. Ver resultados

```sql
-- transacciones diarias y anomalías detectadas
SELECT * FROM transaccion_diaria LIMIT 20;
SELECT * FROM resumen_diario ORDER BY fecha;

-- intereses calculados
SELECT * FROM cuenta_interes LIMIT 20;

-- movimientos anuales y estado de cuenta por cuenta
SELECT * FROM movimiento_anual LIMIT 20;
SELECT * FROM estado_cuenta_anual ORDER BY cuenta_id;

-- filas descartadas por dato irrecuperable, y por qué
SELECT job_name, motivo, COUNT(*) FROM registro_error GROUP BY job_name, motivo ORDER BY 3 DESC;
```

## Tasas de interés aplicadas (ejemplo)

Configurables en `application.yml` (`intereses.tasa-*`):

| Tipo de cuenta | Tasa mensual |
|---|---|
| ahorro | 0.5% |
| préstamo | 1.2% |
| hipoteca | 0.8% |

Si el tipo de cuenta no es ninguno de los anteriores (dato legacy sucio, ej. `-1` o
`unknown`), se aplica tasa 0 y queda un log de advertencia (no se descarta la cuenta).

## Tests

```bash
mvn test
```

Incluye tests unitarios de `TransaccionProcessor` que cubren: parseo de los 4 formatos de
fecha, marcado de anomalías (monto <= 0, tipo inválido) y descarte de filas irrecuperables
(fecha inválida, monto vacío).
